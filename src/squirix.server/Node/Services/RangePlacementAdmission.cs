using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Last veto before proposing optional work. Neither elections nor committed recovery consult this gate.</summary>
internal static class RangePlacementAdmission
{
    internal enum Veto
    {
        None,
        Missing,
        Policy,
        Foreground,
        Latency,
        Throughput,
        Lag,
        Memory,
        Disk,
        Cpu,
        Network,
        Flush,
    }

    internal static Veto Check(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock)
        => InspectHosts(state, intent, windows, clock, batch: false);

    internal static Veto CheckBatch(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock)
        => InspectHosts(state, intent, windows, clock, batch: true);

    private static Veto InspectHosts(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock, bool batch)
    {
        try
        {
            if (state.Ranges?.Metadata.Budget is not { } budget || !RangeObservationSet.Valid(state, windows, clock))
                return Veto.Missing;

            bool continuation = false;
            if (batch)
            {
                if (state.Ranges.Metadata.Placement.Pending != intent ||
                    intent.Kind is not (RangePlacementKind.Transfer or RangePlacementKind.Colocate or RangePlacementKind.SplitAndMove))
                    return Veto.Policy;
                foreach (var overlay in state.Ranges.Metadata.Overlays)
                    continuation |= overlay.Plan == intent.Id;
                if (!continuation && RangePlacementProgress.Resolve(state, intent, out _) != RangePlacementProgress.Step.Transfer)
                    return Veto.Policy;
            }

            var frame = new RangePlacementFrame();
            if (!frame.TryLoad(state, windows))
                return Veto.Missing;
            // A recommendation receives its actual operation ID only when the coordinator proposes it.
            var candidate = intent.Id == Guid.Empty ? intent with { Id = Guid.AllBitsSet } : intent;
            if (!candidate.HasShape() || (!batch && !candidate.Eligible(state)) || candidate.Peak > 10000 ||
                (candidate.ReplicatedBytes > 0 && candidate.Milliseconds == 0) ||
                (candidate.Kind == RangePlacementKind.Leader && (frame.Leader(candidate.Group) != candidate.SourceNode ||
                 frame.LeaderTerm(candidate.Group) != candidate.LeaderTerm || !frame.CanLead(candidate.Target, candidate.Group))))
                return Veto.Policy;

            var source = state.Groups!.FindPlacement(candidate.Group)!.EffectiveVoters;
            bool moving = candidate.Kind is RangePlacementKind.Transfer or RangePlacementKind.Colocate or RangePlacementKind.SplitAndMove;
            var target = moving ? state.Groups.FindPlacement(Guid.ParseExact(candidate.Target, "N"))!.EffectiveVoters : default;
            bool sampled = false;
            foreach (var limit in budget.Hosts)
            {
                var sample = Array.Find(windows, x => x.Node == limit.NodeId)!;
                bool sends = source.AsSpan().Contains(sample.Node);
                bool receives = moving ? target.AsSpan().Contains(sample.Node) :
                    candidate.Kind == RangePlacementKind.Replica && candidate.Target == sample.Node;
                bool spool = moving && (state.MetadataVoting?.CanVote(sample.Node) ??
                    state.Membership?.FindAdmission(sample.Node)?.OperationId == Guid.Empty);
                var veto = Inspect(limit, sample, candidate, sends || receives || spool, continuation, clock, ref sampled);
                if (veto != Veto.None)
                    return veto;
            }

            return sampled || continuation || candidate.Kind is RangePlacementKind.Merge or RangePlacementKind.Colocate ? Veto.None : Veto.Missing;
        }
        catch (OverflowException)
        {
            return Veto.Missing;
        }
    }

    // Called after observation validation and before a window can extend a hot or cold streak.
    internal static Veto CheckWindow(RangePlacementBudget budget, RangeObservation[] windows, TimeProvider clock)
    {
        bool sampled = false;
        try
        {
            foreach (var host in budget.Hosts)
            {
                var sample = Array.Find(windows, x => x.Node == host.NodeId);
                if (sample == null)
                    return Veto.Missing;

                var veto = Inspect(host, sample, null, false, false, clock, ref sampled);
                if (veto != Veto.None)
                    return veto;
            }
        }
        catch (OverflowException)
        {
            return Veto.Missing;
        }

        return Veto.None;
    }

    private static Veto Inspect(RangePlacementBudgetHost limit, RangeObservation sample, RangePlacementIntent? intent,
        bool participates, bool continuation, TimeProvider clock, ref bool sampled)
    {
        var host = sample.Resources;
        long elapsed = clock.GetElapsedTime(sample.Demand.Started, sample.Demand.Ended).Ticks;
        if (host.WindowTicks <= 0 || limit.Foreground is not { Valid: true } control || elapsed < RangeSamplingPolicy.Duration.Ticks ||
            elapsed >= RangeSamplingPolicy.MaximumAge.Ticks || (!continuation && sample.Storage == null) ||
            host.CatalogDiskBytes < 0 || host.CatalogFlushTicks < 0 || host.CatalogNetworkBytes < 0)
            return Veto.Missing;
        foreach (var group in host.Groups)
        {
            if (group.FlushTicks < 0)
                return Veto.Missing;
            if (group.LagTicks > 2 * TimeSpan.TicksPerSecond)
                return Veto.Lag;
        }

        Span<long> histogram = stackalloc long[256];
        histogram.Clear();
        long clients = 0;
        long completed = 0;
        foreach (var row in sample.Demand.Rows)
        {
            if (row.Refusals != 0 || row.Failures != 0 || row.Ambiguous != 0)
                return Veto.Foreground;
            if (row.Completed != 0 && !RangeDemandSketch.TryMergeHistogram(histogram, row.Histogram))
                return Veto.Missing;
            clients = checked(clients + row.ClientBytes);
            completed = checked(completed + row.Completed);
        }
        if (completed != 0)
        {
            if (completed < RangeSamplingPolicy.MinimumRequests || !RangeDemandSketch.TryP99(histogram, out long p99))
                return Veto.Missing;
            if ((Int128)p99 * 100 > (Int128)control.ControlP99Ticks * 110)
                return Veto.Latency;
            if ((Int128)completed * TimeSpan.TicksPerSecond * 100 < (Int128)control.ControlRequestsPerSecond * elapsed * 95)
                return Veto.Throughput;
            sampled = true;
        }

        // The planner reports replicated bytes across destinations. Charge the upper bound
        // on every possible sender, recipient and coordinator, with no credit for future cleanup.
        Int128 rate = participates && intent is { ReplicatedBytes: > 0 }
            ? ((Int128)intent.ReplicatedBytes * 1000 + intent.Milliseconds - 1) / intent.Milliseconds : 0;
        var capacity = limit.Capacity;
        var reserved = limit.Reserved;
        var optional = participates ? limit.PerReplica : default;
        if (((Int128)host.ResidentBytes + reserved.Memory) * 5 >= (Int128)capacity.Memory * 4)
            return Veto.Memory;
        if (((Int128)host.BackedBytes + reserved.Disk + ((Int128)host.Groups.Length * limit.PerReplica.Disk)) * 5 >=
            (Int128)capacity.Disk * 4 || !Fits(control.DiskBytesPerSecond, control.ReservedDiskBytesPerSecond,
                Rate(host.DiskBytes, host.WindowTicks), rate))
            return Veto.Disk;
        if (!Fits(capacity.Cpu, reserved.Cpu, Rate(host.CpuTicks, host.WindowTicks), optional.Cpu))
            return Veto.Cpu;
        if (!Fits(capacity.Network, reserved.Network, Rate(host.NetworkBytes, host.WindowTicks) + Rate(clients, elapsed),
            Int128.Max(optional.Network, rate)))
            return Veto.Network;
        return Fits(capacity.Flush, reserved.Flush, host.FlushTicks, optional.Flush) ? Veto.None : Veto.Flush;
    }

    private static bool Fits(long capacity, long reserved, Int128 observed, Int128 optional) =>
        optional * 10 <= capacity && observed + reserved + optional <= capacity;

    private static Int128 Rate(long bytes, long ticks) => (((Int128)bytes * TimeSpan.TicksPerSecond) + ticks - 1) / ticks;
}
