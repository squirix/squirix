using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Last veto before proposing optional work. Neither elections nor committed recovery consult this gate.</summary>
internal static class RangePlacementAdmission
{
    internal enum Veto
    {
        /// <summary>No restriction applies.</summary>
        None = 0,

        /// <summary>Required observations are absent.</summary>
        Missing = 1,

        /// <summary>Apply the placement policy.</summary>
        Policy = 2,

        /// <summary>Client operations need the available resources.</summary>
        Foreground = 3,

        /// <summary>Client latency exceeds the budget.</summary>
        Latency = 4,

        /// <summary>Throughput is below the required level.</summary>
        Throughput = 5,

        /// <summary>Replication lag exceeds the budget.</summary>
        Lag = 6,

        /// <summary>The memory budget is exhausted.</summary>
        Memory = 7,

        /// <summary>The disk budget is exhausted.</summary>
        Disk = 8,

        /// <summary>The CPU budget is exhausted.</summary>
        Cpu = 9,

        /// <summary>Insufficient network capacity remains.</summary>
        Network = 10,

        /// <summary>Durable flushes exceed their budget.</summary>
        Flush = 11,

        /// <summary>All hosts reported complete, empty windows for a manual election.</summary>
        Idle = 12,
    }

    internal static Veto Check(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock) =>
        InspectHosts(state, intent, windows, clock, false);

    internal static Veto CheckBatch(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock) =>
        InspectHosts(state, intent, windows, clock, true);

    /// <summary>Called after observation validation and before a window can extend a hot or cold streak.</summary>
    /// <param name="budget">The remaining resource budget.</param>
    /// <param name="windows">The observation windows.</param>
    /// <param name="clock">The time source for the observation.</param>
    /// <returns>The reason to reject the observation window, if any.</returns>
    internal static Veto CheckWindow(RangePlacementBudget budget, RangeObservation[] windows, TimeProvider clock)
    {
        var sampled = false;
        try
        {
            foreach (var host in budget.Hosts)
            {
                var sample = FindSample(windows, host.NodeId);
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

    private static Veto CheckForeground(RangeObservation sample, RangeForegroundBudget control, long elapsed, ref bool sampled, out long clients)
    {
        Span<long> histogram = stackalloc long[256];
        histogram.Clear();
        clients = 0;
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
            if (completed < RangeSamplingPolicy.MinimumRequests || !RangeDemandSketch.TryP99(histogram, out var p99))
                return Veto.Missing;
            if ((Int128)p99 * 100 > (Int128)control.ControlP99Ticks * 110)
                return Veto.Latency;
            if ((Int128)completed * TimeSpan.TicksPerSecond * 100 < (Int128)control.ControlRequestsPerSecond * elapsed * 95)
                return Veto.Throughput;
            sampled = true;
        }

        return Veto.None;
    }

    private static Veto CheckLag(RangeHostResources host)
    {
        foreach (var group in host.Groups)
        {
            if (group.FlushTicks < 0)
                return Veto.Missing;
            if (group.LagTicks > 2 * TimeSpan.TicksPerSecond)
                return Veto.Lag;
        }

        return Veto.None;
    }

    private static RangeObservation? FindSample(RangeObservation[] windows, string node)
    {
        foreach (var sample in windows)
        {
            if (string.Equals(sample.Node, node, StringComparison.Ordinal))
                return sample;
        }

        return null;
    }

    private static bool Fits(long capacity, long reserved, Int128 observed, Int128 optional) => optional * 10 <= capacity && observed + reserved + optional <= capacity;

    private static Veto Inspect(
        RangePlacementBudgetHost limit,
        RangeObservation sample,
        RangePlacementIntent? intent,
        bool participates,
        bool continuation,
        TimeProvider clock,
        ref bool sampled)
    {
        var host = sample.Resources;
        var elapsed = clock.GetElapsedTime(sample.Demand.Started, sample.Demand.Ended).Ticks;
        if (host.WindowTicks <= 0 || limit.Foreground is not { Valid: true } control || elapsed < RangeSamplingPolicy.Duration.Ticks ||
            elapsed >= RangeSamplingPolicy.MaximumAge.Ticks || (!continuation && sample.Storage == null) || host.CatalogDiskBytes < 0 || host.CatalogFlushTicks < 0 ||
            host.CatalogNetworkBytes < 0)
            return Veto.Missing;
        var lag = CheckLag(host);
        if (lag != Veto.None)
            return lag;

        var foreground = CheckForeground(sample, control, elapsed, ref sampled, out var clients);
        if (foreground != Veto.None)
            return foreground;

        // The planner reports replicated bytes across destinations. Charge the upper bound
        // on every possible sender, recipient and coordinator, with no credit for future cleanup.
        var rate = participates && intent is { ReplicatedBytes: > 0 } ? (((Int128)intent.ReplicatedBytes * 1000) + intent.Milliseconds - 1) / intent.Milliseconds : 0;
        var capacity = limit.Capacity;
        var reserved = limit.Reserved;
        var optional = participates ? limit.PerReplica : default;
        if (((Int128)host.ResidentBytes + reserved.Memory) * 5 >= (Int128)capacity.Memory * 4)
            return Veto.Memory;
        if (((Int128)host.BackedBytes + reserved.Disk + ((Int128)host.Groups.Length * limit.PerReplica.Disk)) * 5 >= (Int128)capacity.Disk * 4 || !Fits(
                control.DiskBytesPerSecond,
                control.ReservedDiskBytesPerSecond,
                Rate(host.DiskBytes, host.WindowTicks),
                rate))
            return Veto.Disk;
        if (!Fits(capacity.Cpu, reserved.Cpu, Rate(host.CpuTicks, host.WindowTicks), optional.Cpu))
            return Veto.Cpu;
        var networkFits = Fits(capacity.Network, reserved.Network, Rate(host.NetworkBytes, host.WindowTicks) + Rate(clients, elapsed), Int128.Max(optional.Network, rate));
        return networkFits switch
        {
            false => Veto.Network,
            true when Fits(capacity.Flush, reserved.Flush, host.FlushTicks, optional.Flush) => Veto.None,
            _ => Veto.Flush,
        };
    }

    private static Veto InspectHosts(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock, bool batch)
    {
        try
        {
            if (state.Ranges?.Metadata.Budget is not { } budget || !RangeObservationSet.Valid(state, windows, clock))
                return Veto.Missing;

            var continuation = false;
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
            var candidate = WithOperationId(intent);
            return ViolatesPolicy(candidate, state, frame, batch) ? Veto.Policy : InspectParticipants(state, budget, candidate, windows, clock, continuation);
        }
        catch (OverflowException)
        {
            return Veto.Missing;
        }
    }

    private static Veto InspectParticipants(
        CatalogCheckpoint state,
        RangePlacementBudget budget,
        RangePlacementIntent candidate,
        RangeObservation[] windows,
        TimeProvider clock,
        bool continuation)
    {
        var source = state.Groups!.FindPlacement(candidate.Group)!.EffectiveVoters;
        var moving = candidate.Kind is RangePlacementKind.Transfer or RangePlacementKind.Colocate or RangePlacementKind.SplitAndMove;
        var target = moving ? state.Groups.FindPlacement(Guid.ParseExact(candidate.Target, "N"))!.EffectiveVoters : default;
        var sampled = false;
        foreach (var limit in budget.ActiveHosts(state.Membership))
        {
            var sample = FindSample(windows, limit.NodeId)!;
            var sends = source.AsSpan().Contains(sample.Node);
            var receives = moving
                ? target.AsSpan().Contains(sample.Node)
                : candidate.Kind == RangePlacementKind.Replica && string.Equals(candidate.Target, sample.Node, StringComparison.Ordinal);
            var spool = moving && (state.MetadataVoting?.CanVote(sample.Node) ?? state.Membership?.FindAdmission(sample.Node)?.OperationId == Guid.Empty);
            var veto = Inspect(limit, sample, candidate, sends || receives || spool, continuation, clock, ref sampled);
            if (veto != Veto.None)
                return veto;
        }

        return sampled || continuation || candidate.Kind is RangePlacementKind.Merge or RangePlacementKind.Colocate
            ? Veto.None
            : CheckIdleElection(candidate, windows, clock);
    }

    private static Veto CheckIdleElection(RangePlacementIntent candidate, RangeObservation[] windows, TimeProvider clock)
    {
        if (candidate is not { Kind: RangePlacementKind.Leader, Manual: not null })
            return Veto.Missing;

        var now = clock.GetTimestamp();
        foreach (var window in windows)
        {
            if (window.Demand.Rows.Length != 0 || window.Demand.Confidence(null, clock, now) != RangeConfidence.Idle)
                return Veto.Missing;
        }

        return Veto.Idle;
    }

    private static Int128 Rate(long bytes, long ticks) => (((Int128)bytes * TimeSpan.TicksPerSecond) + ticks - 1) / ticks;

    private static bool ViolatesPolicy(RangePlacementIntent candidate, CatalogCheckpoint state, RangePlacementFrame frame, bool batch) => !candidate.HasShape() ||
        (!batch && !candidate.Eligible(state)) || candidate.Peak > 10000 || candidate is { ReplicatedBytes: > 0, Milliseconds: 0 } ||
        (candidate.Kind == RangePlacementKind.Leader && (!string.Equals(frame.Leader(candidate.Group), candidate.SourceNode, StringComparison.Ordinal) ||
                                                         frame.LeaderTerm(candidate.Group) != candidate.LeaderTerm || !frame.CanLead(candidate.Target, candidate.Group)));

    private static RangePlacementIntent WithOperationId(RangePlacementIntent intent) => intent.Id == Guid.Empty ? intent with { Id = Guid.AllBitsSet } : intent;
}
