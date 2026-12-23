using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;
using static Squirix.Server.Node.Services.RangePlacementMath;
using static Squirix.Server.Node.Services.RangePlacementScoring;

namespace Squirix.Server.Node.Services;

/// <summary>One coordinator cut. Rates per second (CPU ticks and bytes), peak flush latency in ticks.</summary>
internal sealed class RangePlacementFrame
{
    private readonly Dictionary<string, RangePlacementBudgetHost> _limits = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, RangeObservation> _samples = [with(StringComparer.Ordinal)];
    private readonly Dictionary<string, Host> _hosts = [with(StringComparer.Ordinal)];
    private readonly Dictionary<Guid, string> _leaders = [];
    private readonly Dictionary<Guid, ulong> _terms = [];
    private readonly Dictionary<Guid, (long Common, long Maximum)> _growth = [];
    private readonly Dictionary<string, long> _work = [with(StringComparer.Ordinal)];
    private readonly Dictionary<(Guid Group, Guid Range), RangeDemand> _rows = [];
    private readonly Dictionary<string, int> _pressure = [with(StringComparer.Ordinal)];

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
        var retained = CountRetained(state);
        foreach (var sample in windows)
        {
            if (!TryLoadHost(state, sample, retained))
                return false;
        }

        return HasAllVoters(state);
    }

    /// <summary>
    /// Compare every option and no action at the same horizon. Credit only growth
    /// corroborated on every voter. Already resident bytes remain on the old host.
    /// </summary>
    /// <param name="state">The catalog state for this operation.</param>
    /// <param name="history">The retained history.</param>
    internal void IncludeGrowth(CatalogCheckpoint state, RangePlacementHistory history)
    {
        foreach (var placement in state.Groups!.Placements)
        {
            var group = placement.Plan.GroupId;
            if (Leader(group) == null)
                continue;
            var common = long.MaxValue;
            long maximum = 0;
            foreach (var voter in placement.EffectiveVoters)
            {
                var growth = history.Growth(voter, group);
                common = Math.Min(common, growth);
                maximum = Math.Max(maximum, growth);
                var host = _hosts[voter];
                var demand = Add(host.Before, new RangePlacementResources(growth, 0, 0, 0, 0));
                _hosts[voter] = host with { Before = demand, Peak = demand, Settled = demand };
            }

            _growth.Add(group, (common, maximum));
        }
    }

    internal bool CanLead(string node, Guid group)
    {
        var limit = _limits[node];
        var leaders = 0;
        foreach (var leader in _leaders.Values)
        {
            if (string.Equals(leader, node, StringComparison.Ordinal))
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
            if (row.Group != group || (range is not null && row.Range != range))
                continue;
            service = checked(service + row.ServiceTicks);
            bytes = checked(bytes + row.ClientBytes);
        }

        // Apportion measured CPU by occupied execution time. Idle time is never credited to a move.
        var share = Scale(sample.Resources.CpuTicks, service, Math.Max(sample.Resources.WindowTicks, _work[source]));
        return new RangePlacementResources(0, 0, Rate(share, sample.Resources.WindowTicks), Rate(bytes, sample.Resources.WindowTicks), 0);
    }

    internal RangePlacementResources LeaderShift(string leader, string target, Guid group)
    {
        var client = Leadership(leader, group);
        var fanout = Replication(leader, group).Network;
        var inbound = Replication(target, group).Network;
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

        var share = Scale(sample.Resources.CpuTicks, apply, Math.Max(sample.Resources.WindowTicks, _work[node]));
        return new RangePlacementResources(0, 0, Rate(share, sample.Resources.WindowTicks), Rate(bytes, sample.Resources.WindowTicks), 0);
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
            if (row.Group == group && (range is null || row.Range == range))
                bytes = checked(bytes + row.ReplicaBytes);
        }

        return Rate(bytes, sample.Resources.WindowTicks);
    }

    internal Host[] ProjectReplica(
        (string Source, string Destination) nodes,
        in RangePlacementResources shift,
        ReadOnlySpan<string> voters,
        long bytes,
        long mutations,
        Guid group,
        out Cost cost)
    {
        var (source, destination) = nodes;
        const long horizon = RangePlacementHistory.HorizonSeconds;
        var (common, growth) = _growth.GetValueOrDefault(group);
        var hosts = Project(
            nodes,
            in shift,
            voters,
            [destination],
            (bytes, Math.Max(mutations, Divide(growth, horizon))),
            out cost);
        if (Movement(RangePlacementKind.Replica, in cost, out var elapsed) != Rejection.None)
            return hosts;

        // The removed voter still receives writes through catch-up. Only growth after
        // that point can be avoided. The learner needs a full copy plus all growth.
        var avoided = Scale(common, Math.Max(0, (horizon * 1000) - elapsed), horizon * 1000);
        for (var i = 0; i < hosts.Length; i++)
        {
            var host = hosts[i];
            if (string.Equals(host.Node, source, StringComparison.Ordinal))
                hosts[i] = host with { Settled = Subtract(host.Settled, new RangePlacementResources(avoided, 0, 0, 0, 0)) };
            if (string.Equals(host.Node, destination, StringComparison.Ordinal))
            {
                var unit = _limits[destination].PerReplica;
                var extra = new RangePlacementResources(
                    checked(Math.Max(0, unit.Memory - bytes) + growth),
                    checked(unit.Disk + growth),
                    0,
                    0,
                    0);
                hosts[i] = host with { Peak = Add(host.Peak, in extra), Settled = Add(host.Settled, in extra) };
            }

            var peak = hosts[i].Peak;
            var recovery = _limits[host.Node].PerReplica;
            if (peak.Memory + ((Int128)2 * recovery.Memory) > host.Capacity.Memory ||
                peak.Disk + ((Int128)2 * recovery.Disk) > host.Capacity.Disk)
                return [];
        }

        return hosts;
    }

    internal Host[] Project(
        (string Source, string Destination) nodes,
        in RangePlacementResources shift,
        ReadOnlySpan<string> senders,
        ReadOnlySpan<string> recipients,
        (long Bytes, long MutationBytesPerSecond) transfer,
        out Cost cost,
        Guid movedGroup = default)
    {
        var (bytes, mutations) = transfer;
        var hosts = new Host[_hosts.Count];
        var index = 0;
        var replica = MaximumReplication(senders, movedGroup);
        var spare = long.MaxValue;
        long lag = 0;
        foreach (var host in _hosts.Values)
        {
            var receives = recipients.Contains(host.Node);
            var sends = senders.Contains(host.Node);
            var settled = ProjectSettled(in host, nodes, in shift, in replica, sends, receives && movedGroup != Guid.Empty);
            var peak = Max(in settled, host.Before);
            RangePlacementResources background = default;
            if (receives || sends)
            {
                var limit = _limits[host.Node];
                var rate = Math.Min(host.Capacity.Network / 10, host.Capacity.Network - peak.Network);
                if (!limit.Eligible || rate <= 0)
                {
                    cost = default;
                    return [];
                }

                spare = Math.Min(spare, rate);
                lag = Math.Max(lag, host.LagMilliseconds);
                background = new RangePlacementResources(0, 0, limit.PerReplica.Cpu, rate, limit.PerReplica.Flush);
                var staging = new RangePlacementResources(Math.Min(32L << 20, bytes), bytes, 0, 0, 0);
                if (receives && !sends)
                    settled = Add(in settled, new RangePlacementResources(bytes, bytes, 0, 0, 0));

                // No credit for retained copies before proven cleanup.
                peak = Add(Add(Max(in peak, in settled), in staging), in background);
            }

            hosts[index++] = host with { Settled = settled, Peak = peak, Background = background };
        }

        cost = recipients.IsEmpty
            ? default
            : new Cost(
                checked(bytes * recipients.Length),
                spare,
                checked(mutations * recipients.Length),
                lag);
        return hosts;
    }

    private static Dictionary<string, int> CountRetained(CatalogCheckpoint state)
    {
        var retained = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var placement in state.Groups!.Placements)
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

        return retained;

        void Retain(string node)
        {
            retained[node] = checked(retained.GetValueOrDefault(node) + 1);
        }
    }

    private static bool IncludesGroup(RangeObservation sample, Guid id)
    {
        foreach (var group in sample.Resources.Groups)
        {
            if (group.GroupId == id)
                return true;
        }

        return false;
    }

    private bool HasAllVoters(CatalogCheckpoint state)
    {
        foreach (var placement in state.Groups!.Placements)
        {
            var id = placement.Plan.GroupId;
            if (RangeGroupLifecycle.IsRetired(state, id))
                continue;
            if (placement.Learner is { Promotion: null } || !_leaders.TryGetValue(id, out var leader) ||
                !placement.EffectiveVoters.AsSpan().Contains(leader))
                return false;
            foreach (var node in placement.EffectiveVoters)
            {
                if (!_samples.TryGetValue(node, out var host) || !IncludesGroup(host, id))
                    return false;
            }
        }

        return true;
    }

    private bool TryLoadHost(CatalogCheckpoint state, RangeObservation sample, Dictionary<string, int> retained)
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
        if (!TryLoadReplicas(sample, out var lag))
            return false;

        long client = 0;
        long work = 0;

        foreach (var row in sample.Demand.Rows)
        {
            if (row.ServiceTicks < 0 || row.ApplyTicks < 0 || row.ClientBytes < 0 || row.ReplicaBytes < 0 ||
                row.TransferBytes != 0 || row.TransferTicks != 0)
                return false;
            client = checked(client + row.ClientBytes);
            work = checked(work + row.ServiceTicks + row.ApplyTicks);
            if (string.Equals(Leader(row.Group), sample.Node, StringComparison.Ordinal) && !_rows.TryAdd((row.Group, row.Range), row))
                return false;
        }

        _work.Add(sample.Node, work);
        var copies = checked(resources.Groups.Length + retained.GetValueOrDefault(sample.Node));
        var before = Add(limit.Reserved, new RangePlacementResources(
            Math.Max(resources.ResidentBytes, checked(limit.PerReplica.Memory * copies)),
            checked(resources.BackedBytes + (limit.PerReplica.Disk * copies)),
            Rate(resources.CpuTicks, resources.WindowTicks),
            Rate(checked(resources.NetworkBytes + client), resources.WindowTicks),
            resources.FlushTicks));
        if (!TryWorkingPressure(in before, limit.Capacity, out var used))
            return false;
        _pressure.Add(sample.Node, used);
        _hosts.Add(sample.Node, new Host(sample.Node, limit.Capacity, before, before, before, default, lag));
        return true;
    }

    private bool TryLoadReplicas(RangeObservation sample, out long lag)
    {
        lag = 0;
        foreach (var replica in sample.Resources.Groups)
        {
            if (!replica.Complete || replica.LagTicks < 0 || replica.LagEntries < 0 ||
                replica.TransferBytes != 0 || replica.NetworkBytes < 0 || replica.DiskBytes < 0)
                return false;
            lag = Math.Max(lag, Divide(replica.LagTicks, TimeSpan.TicksPerMillisecond));
            if (string.Equals(replica.LeaderId, sample.Node, StringComparison.Ordinal))
            {
                if (!_leaders.TryAdd(replica.GroupId, sample.Node))
                    return false;
                _terms.Add(replica.GroupId, replica.Term);
            }
        }

        return true;
    }

    private RangePlacementResources MaximumReplication(ReadOnlySpan<string> senders, Guid movedGroup)
    {
        RangePlacementResources replica = default;
        if (movedGroup != Guid.Empty)
        {
            // A subrange can account for the entire write workload. Carry the upper envelope to
            // every new voter and the original leader fanout to the new leader, including overlap.
            foreach (var sender in senders)
                replica = Max(in replica, Replication(sender, movedGroup));
        }

        return replica;
    }
}
