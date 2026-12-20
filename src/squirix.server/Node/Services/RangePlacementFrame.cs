using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;
using static Squirix.Server.Node.Services.RangePlacementScoring;

namespace Squirix.Server.Node.Services;

/// <summary>One coordinator cut. Rates per second (CPU ticks and bytes), peak flush latency in ticks.</summary>
internal sealed class RangePlacementFrame
{
    private readonly Dictionary<string, RangePlacementBudgetHost> _limits = new(StringComparer.Ordinal);
    private readonly Dictionary<string, RangeObservation> _samples = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Host> _hosts = new(StringComparer.Ordinal);
    private readonly Dictionary<Guid, string> _leaders = [];
    private readonly Dictionary<Guid, ulong> _terms = [];
    private readonly Dictionary<Guid, (long Common, long Maximum)> _growth = [];
    private readonly Dictionary<string, long> _work = new(StringComparer.Ordinal);
    private readonly Dictionary<(Guid Group, Guid Range), RangeDemand> _rows = [];
    private readonly Dictionary<string, int> _pressure = new(StringComparer.Ordinal);

    internal IReadOnlyDictionary<string, int> Pressure => _pressure;

    internal RangeDemand? Demand(Guid group, Guid range) => _rows.GetValueOrDefault((group, range));

    internal string? Leader(Guid group) => _leaders.GetValueOrDefault(group);

    internal ulong LeaderTerm(Guid group) => _terms[group];

    internal bool TryLoad(CatalogCheckpoint state, RangeObservation[] windows)
    {
        if (state.Ranges?.Metadata.Budget is not { } budget || windows.Length != budget.Hosts.Length ||
            state.Groups == null || !budget.FitsExisting(state) || _limits.Count > 0)
            return false;

        foreach (var limit in budget.Hosts)
            _limits.Add(limit.NodeId, limit);
        var retained = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var placement in state.Groups.Placements)
        {
            foreach (var prior in placement.PriorLearners)
                Retain(prior.Plan.ReplacedNodeId);
            if (placement.Learner is { Promotion: not null } promoted)
                Retain(promoted.Plan.ReplacedNodeId);
            if (RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId))
            {
                foreach (var voter in placement.EffectiveVoters)
                    Retain(voter);
            }
        }

        void Retain(string node) => retained[node] = checked(retained.GetValueOrDefault(node) + 1);
        foreach (var sample in windows)
        {
            if (!_limits.TryGetValue(sample.Node, out var limit) || !_samples.TryAdd(sample.Node, sample) ||
                state.Membership?.FindNode(sample.Node)?.Incarnation != limit.Incarnation)
                return false;
            var resources = sample.Resources;
            if (!resources.Complete || resources.WindowTicks < RangeSamplingPolicy.Duration.Ticks ||
                resources.WindowTicks >= RangeSamplingPolicy.MaximumAge.Ticks ||
                resources.TransferBytes != 0 || resources.DiskBytes < 0 || resources.NetworkBytes < 0 ||
                resources.CpuTicks < 0 || resources.ResidentBytes < 0 || resources.BackedBytes < 0 || resources.FlushTicks < 0)
                return false;
            long client = 0;
            long work = 0;
            long lag = 0;
            foreach (var replica in resources.Groups)
            {
                if (!replica.Complete || replica.LagTicks < 0 || replica.LagEntries < 0 ||
                    replica.TransferBytes != 0 || replica.NetworkBytes < 0 || replica.DiskBytes < 0)
                    return false;
                lag = Math.Max(lag, Divide(replica.LagTicks, TimeSpan.TicksPerMillisecond));
                if (replica.LeaderId == sample.Node)
                {
                    if (!_leaders.TryAdd(replica.GroupId, sample.Node))
                        return false;
                    _terms.Add(replica.GroupId, replica.Term);
                }
            }

            foreach (var row in sample.Demand.Rows)
            {
                if (row.ServiceTicks < 0 || row.ApplyTicks < 0 || row.ClientBytes < 0 || row.ReplicaBytes < 0 ||
                    row.TransferBytes != 0 || row.TransferTicks != 0)
                    return false;
                client = checked(client + row.ClientBytes);
                work = checked(work + row.ServiceTicks + row.ApplyTicks);
                if (Leader(row.Group) == sample.Node && !_rows.TryAdd((row.Group, row.Range), row))
                    return false;
            }

            _work.Add(sample.Node, work);
            int copies = checked(resources.Groups.Length + retained.GetValueOrDefault(sample.Node));
            var before = Add(limit.Reserved, new RangePlacementResources(
                Math.Max(resources.ResidentBytes, checked(limit.PerReplica.Memory * copies)),
                checked(resources.BackedBytes + (limit.PerReplica.Disk * copies)),
                Rate(resources.CpuTicks, resources.WindowTicks), Rate(checked(resources.NetworkBytes + client), resources.WindowTicks),
                resources.FlushTicks));
            if (!TryWorkingPressure(before, limit.Capacity, out int used))
                return false;
            _pressure.Add(sample.Node, used);
            _hosts.Add(sample.Node, new Host(sample.Node, limit.Capacity, before, before, before, default, lag));
        }

        foreach (var placement in state.Groups.Placements)
        {
            Guid id = placement.Plan.GroupId;
            if (RangeGroupLifecycle.IsRetired(state, id))
                continue;
            if (placement.Learner is { Promotion: null } || !_leaders.TryGetValue(id, out var leader) ||
                !placement.EffectiveVoters.AsSpan().Contains(leader))
                return false;
            foreach (var node in placement.EffectiveVoters)
            {
                if (!_samples.TryGetValue(node, out var host) || !Array.Exists(host.Resources.Groups, x => x.GroupId == id))
                    return false;
            }
        }

        return true;
    }

    // Compare every option and no action at the same horizon. Credit only growth
    // corroborated on every voter. Already resident bytes remain on the old host.
    internal void IncludeGrowth(CatalogCheckpoint state, RangePlacementHistory history)
    {
        foreach (var placement in state.Groups!.Placements)
        {
            var group = placement.Plan.GroupId;
            if (Leader(group) == null)
                continue;
            long common = long.MaxValue;
            long maximum = 0;
            foreach (string voter in placement.EffectiveVoters)
            {
                long growth = history.Growth(voter, group);
                common = Math.Min(common, growth);
                maximum = Math.Max(maximum, growth);
                var host = _hosts[voter];
                var demand = Add(host.Before, new(growth, 0, 0, 0, 0));
                _hosts[voter] = host with { Before = demand, Peak = demand, Settled = demand };
            }
            _growth.Add(group, (common, maximum));
        }
    }

    internal bool CanLead(string node, Guid group)
    {
        var limit = _limits[node];
        int leaders = 0;
        foreach (var leader in _leaders.Values)
        {
            if (leader == node)
                leaders++;
        }

        return limit.Eligible && leaders < limit.LeaderLimit &&
            Array.Exists(_samples[node].Resources.Groups, x => x.GroupId == group && x.LagEntries == 0);
    }

    internal RangePlacementResources Leadership(string source, Guid group, Guid? range = null)
    {
        var sample = _samples[source];
        long service = 0;
        long bytes = 0;
        foreach (var row in sample.Demand.Rows)
        {
            if (row.Group != group || (range.HasValue && row.Range != range))
                continue;
            service = checked(service + row.ServiceTicks);
            bytes = checked(bytes + row.ClientBytes);
        }

        // Apportion measured CPU by occupied execution time. Idle time is never credited to a move.
        long share = Scale(sample.Resources.CpuTicks, service, Math.Max(sample.Resources.WindowTicks, _work[source]));
        return new(0, 0, Rate(share, sample.Resources.WindowTicks), Rate(bytes, sample.Resources.WindowTicks), 0);
    }

    internal RangePlacementResources LeaderShift(string leader, string target, Guid group)
    {
        var client = Leadership(leader, group);
        long fanout = Replication(leader, group).Network;
        long inbound = Replication(target, group).Network;
        return client with { Network = checked(client.Network + Math.Max(0, fanout - inbound)) };
    }

    internal RangePlacementResources Replication(string node, Guid group)
    {
        var sample = _samples[node];
        long apply = 0;
        long bytes = 0;
        foreach (var row in sample.Demand.Rows)
        {
            if (row.Group == group)
                apply = checked(apply + row.ApplyTicks);
        }

        foreach (var replica in sample.Resources.Groups)
        {
            if (replica.GroupId == group)
                bytes = replica.NetworkBytes;
        }

        long share = Scale(sample.Resources.CpuTicks, apply, Math.Max(sample.Resources.WindowTicks, _work[node]));
        return new(0, 0, Rate(share, sample.Resources.WindowTicks), Rate(bytes, sample.Resources.WindowTicks), 0);
    }

    internal bool TrySize(string source, Guid group, Guid? range, TimeProvider clock, out long bytes)
    {
        bytes = 0;
        if (!_samples[source].TryStorage(group, range, clock, out var estimate) || !estimate.StableMembership ||
            estimate.ResidentBytes < 0 || estimate.BackedBytes < 0)
            return false;
        bytes = checked(estimate.ResidentBytes + estimate.BackedBytes);
        return bytes >= 0;
    }

    internal bool PreferBytes(string node)
    {
        var h = _hosts[node];
        return (Int128)h.Before.Network * h.Capacity.Cpu > (Int128)h.Before.Cpu * h.Capacity.Network;
    }

    internal long Mutations(string node, Guid group, Guid? range)
    {
        var sample = _samples[node];
        long bytes = 0;
        foreach (var row in sample.Demand.Rows)
        {
            if (row.Group == group && (!range.HasValue || row.Range == range))
                bytes = checked(bytes + row.ReplicaBytes);
        }

        return Rate(bytes, sample.Resources.WindowTicks);
    }

    internal Host[] ProjectReplica(string source, string destination, RangePlacementResources shift,
        ReadOnlySpan<string> voters, long bytes, long mutations, Guid group, out Cost cost)
    {
        const long Horizon = RangePlacementHistory.HorizonSeconds;
        var (common, growth) = _growth.GetValueOrDefault(group);
        var hosts = Project(source, destination, shift, voters, [destination], bytes,
            Math.Max(mutations, Divide(growth, Horizon)), out cost);
        if (Movement(RangePlacementKind.Replica, cost, out long elapsed) != Rejection.None)
            return hosts;

        // The removed voter still receives writes through catch-up. Only growth after
        // that point can be avoided. The learner needs a full copy plus all growth.
        long avoided = Scale(common, Math.Max(0, (Horizon * 1000) - elapsed), Horizon * 1000);
        for (int i = 0; i < hosts.Length; i++)
        {
            var host = hosts[i];
            if (host.Node == source)
                hosts[i] = host with { Settled = Subtract(host.Settled, new(avoided, 0, 0, 0, 0)) };
            if (host.Node == destination)
            {
                var unit = _limits[destination].PerReplica;
                var extra = new RangePlacementResources(checked(Math.Max(0, unit.Memory - bytes) + growth),
                    checked(unit.Disk + growth), 0, 0, 0);
                hosts[i] = host with { Peak = Add(host.Peak, extra), Settled = Add(host.Settled, extra) };
            }
            var peak = hosts[i].Peak;
            var recovery = _limits[host.Node].PerReplica;
            if (peak.Memory + ((Int128)2 * recovery.Memory) > host.Capacity.Memory ||
                peak.Disk + ((Int128)2 * recovery.Disk) > host.Capacity.Disk)
                return [];
        }
        return hosts;
    }

    internal Host[] Project(string source, string destination, RangePlacementResources shift,
        ReadOnlySpan<string> senders, ReadOnlySpan<string> recipients, long bytes, long mutations, out Cost cost, Guid movedGroup = default)
    {
        var hosts = new Host[_hosts.Count];
        int index = 0;
        RangePlacementResources replica = default;
        if (movedGroup != Guid.Empty)
        {
            // A subrange can account for the entire write workload. Carry the upper envelope to
            // every new voter and the original leader fanout to the new leader, including overlap.
            foreach (string sender in senders)
                replica = Max(replica, Replication(sender, movedGroup));
        }

        long spare = long.MaxValue;
        long lag = 0;
        foreach (var host in _hosts.Values)
        {
            var settled = host.Before;
            if (destination != source)
            {
                if (host.Node == source)
                    settled = Subtract(settled, shift);
                if (host.Node == destination)
                    settled = Add(settled, shift);
            }

            bool receives = recipients.Contains(host.Node);
            bool sends = senders.Contains(host.Node);
            if (receives && movedGroup != Guid.Empty)
            {
                if (!sends)
                    settled = Add(settled, replica);
                else if (host.Node == destination && source != destination)
                    settled = Add(settled, replica with { Cpu = 0 });
            }

            var peak = Max(settled, host.Before);
            RangePlacementResources background = default;
            if (receives || sends)
            {
                var limit = _limits[host.Node];
                long rate = Math.Min(host.Capacity.Network / 10, host.Capacity.Network - peak.Network);
                if (!limit.Eligible || rate <= 0)
                {
                    cost = default;
                    return [];
                }

                spare = Math.Min(spare, rate);
                lag = Math.Max(lag, host.LagMilliseconds);
                background = new(0, 0, limit.PerReplica.Cpu, rate, limit.PerReplica.Flush);
                var staging = new RangePlacementResources(Math.Min(32L << 20, bytes), bytes, 0, 0, 0);
                if (receives && !sends)
                    settled = Add(settled, new(bytes, bytes, 0, 0, 0));

                // No credit for retained copies before proven cleanup.
                peak = Add(Add(Max(peak, settled), staging), background);
            }

            hosts[index++] = host with { Settled = settled, Peak = peak, Background = background };
        }

        cost = recipients.IsEmpty ? default : new Cost(checked(bytes * recipients.Length), spare,
            checked(mutations * recipients.Length), lag);
        return hosts;
    }

    internal static long Scale(long amount, long part, long total) => checked((long)(((Int128)amount * part) / total));

    private static long Rate(long amount, long ticks) => Divide((Int128)amount * TimeSpan.TicksPerSecond, ticks);

    private static long Divide(Int128 value, long divisor) => checked((long)((value + divisor - 1) / divisor));

    private static RangePlacementResources Max(RangePlacementResources a, RangePlacementResources b) =>
        new(Math.Max(a.Memory, b.Memory), Math.Max(a.Disk, b.Disk), Math.Max(a.Cpu, b.Cpu),
            Math.Max(a.Network, b.Network), Math.Max(a.Flush, b.Flush));

    private static RangePlacementResources Add(RangePlacementResources a, RangePlacementResources b) =>
        new(checked(a.Memory + b.Memory), checked(a.Disk + b.Disk), checked(a.Cpu + b.Cpu),
            checked(a.Network + b.Network), checked(a.Flush + b.Flush));

    private static RangePlacementResources Subtract(RangePlacementResources a, RangePlacementResources b) =>
        new(checked(a.Memory - b.Memory), checked(a.Disk - b.Disk), checked(a.Cpu - b.Cpu),
            checked(a.Network - b.Network), checked(a.Flush - b.Flush));
}
