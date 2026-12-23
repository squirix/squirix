using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Pure policy-1 projections. Scoring never grants permission to start a placement change.</summary>
internal static class RangePlacementScoring
{
    private const int Basis = 10_000;
    private const int NoiseFloor = 200;
    private const int MinimumGain = 500;
    private const int ConsolidationAllowance = 100;
    private const int MaximumLagMilliseconds = 2000;

    internal enum Rejection
    {
        /// <summary>No restriction applies.</summary>
        None = 0,

        /// <summary>The input does not satisfy the required invariants.</summary>
        Invalid = 1,

        /// <summary>The policy has paused placement.</summary>
        Paused = 2,

        /// <summary>The candidate is excluded by policy.</summary>
        Ineligible = 3,

        /// <summary>Required observations are absent.</summary>
        Missing = 4,

        /// <summary>Replication lag exceeds the budget.</summary>
        Lag = 5,

        /// <summary>Peak usage would exceed available resources.</summary>
        Peak = 6,

        /// <summary>Existing background work consumes the budget.</summary>
        Background = 7,

        /// <summary>The proposed move cannot converge.</summary>
        Nonconvergent = 8,

        /// <summary>The calculation exceeded its representable range.</summary>
        Overflow = 9,

        /// <summary>The observed demand does not justify movement.</summary>
        NotHot = 10,

        /// <summary>The predicted improvement is too small.</summary>
        InsufficientGain = 11,

        /// <summary>The candidate conflicts with consolidation.</summary>
        Consolidation = 12,
    }

    internal static bool TryPressure(in RangePlacementResources demand, in RangePlacementResources capacity, out int pressure)
    {
        pressure = 0;
        if (!demand.Nonnegative || !capacity.Positive)
            return false;

        long numerator = demand.Memory, denominator = capacity.Memory;
        Include(demand.Disk, capacity.Disk);
        Include(demand.Cpu, capacity.Cpu);
        Include(demand.Network, capacity.Network);
        Include(demand.Flush, capacity.Flush);
        var scaled = (((Int128)numerator * Basis) + denominator - 1) / denominator;
        if (scaled > int.MaxValue)
            return false;
        pressure = (int)scaled;
        return true;

        void Include(long amount, long limit)
        {
            if ((Int128)amount * denominator > (Int128)numerator * limit)
                (numerator, denominator) = (amount, limit);
        }
    }

    /// <summary>
    /// Pressure is relative to sustainable space. Peak admission below still uses the full
    /// physical limits, so the high watermark can trigger before the recovery reserve is touched.
    /// </summary>
    /// <param name="demand">The projected resource demand.</param>
    /// <param name="capacity">The configured resource limit.</param>
    /// <param name="pressure">The observed resource pressure.</param>
    /// <returns>Whether working pressure could be calculated.</returns>
    internal static bool TryWorkingPressure(in RangePlacementResources demand, in RangePlacementResources capacity, out int pressure) =>
        TryPressure(
            in demand,
            capacity with
            {
                Memory = (long)((Int128)capacity.Memory * 4 / 5),
                Disk = (long)((Int128)capacity.Disk * 4 / 5),
            },
            out pressure);

    internal static Rejection Evaluate(in RangeCatalogPolicy policy, in Candidate candidate, int noise, out Score score)
    {
        score = default;
        var rejection = CheckInputs(in policy, in candidate, noise);
        if (rejection != Rejection.None)
            return rejection;

        rejection = Movement(candidate.Action, candidate.Cost, out var milliseconds);
        if (rejection != Rejection.None)
            return rejection;

        rejection = MeasureHosts(candidate.Hosts, out var before, out var peak, out var settled);
        if (rejection != Rejection.None)
            return rejection;

        score = new Score(before, peak, settled, milliseconds);
        if (candidate.Action is RangePlacementKind.Merge or RangePlacementKind.Colocate)
        {
            var acceptable = candidate.ReclaimedBytes > 0 && before < policy.Low && settled < policy.Low &&
                peak < policy.High && settled - before <= ConsolidationAllowance;
            return acceptable ? Rejection.None : Rejection.Consolidation;
        }

        if (before < policy.High)
            return Rejection.NotHot;

        var gain = before - settled;
        return gain > Math.Max(MinimumGain, noise) ? Rejection.None : Rejection.InsufficientGain;
    }

    /// <summary>Returns the selected candidate index or -1 for no action. The noise band is anchored to the global optimum.</summary>
    /// <param name="policy">The placement constraints.</param>
    /// <param name="candidates">The eligible alternatives.</param>
    /// <param name="noise">The measured noise band.</param>
    /// <returns>The selected candidate index, or -1 if no action qualifies.</returns>
    internal static int Choose(in RangeCatalogPolicy policy, ReadOnlySpan<Candidate> candidates, int noise)
    {
        int best = -1, leader = -1;
        Score optimum = default, leadership = default;
        for (var i = 0; i < candidates.Length; i++)
        {
            var candidate = candidates[i];
            if (Evaluate(in policy, in candidate, noise, out var score) != Rejection.None)
                continue;
            if (best < 0 || Compare(in candidate, in score, candidates[best], in optimum) < 0)
            {
                best = i;
                optimum = score;
            }

            if (candidate.Action == RangePlacementKind.Leader &&
                (leader < 0 || Compare(in candidate, in score, candidates[leader], in leadership) < 0))
            {
                leader = i;
                leadership = score;
            }
        }

        var preferLeader = leader >= 0 && leadership.Settled - optimum.Settled <= Math.Max(NoiseFloor, noise) &&
            (optimum.Milliseconds > 0 || candidates[best].Cost.ReplicatedBytes > 0);
        return preferLeader ? leader : best;
    }

    internal static Rejection Movement(RangePlacementKind action, in Cost cost, out long milliseconds)
    {
        milliseconds = 0;
        if (action is RangePlacementKind.Leader or RangePlacementKind.Merge)
            return cost == default ? Rejection.None : Rejection.Invalid;
        if (cost.ReplicatedBytes < 0 || cost.MutationBytesPerSecond < 0 || cost.CatchUpMilliseconds < 0 ||
            cost.SpareBytesPerSecond <= 0)
            return Rejection.Missing;
        if (cost.MutationBytesPerSecond >= cost.SpareBytesPerSecond)
            return Rejection.Nonconvergent;

        var net = cost.SpareBytesPerSecond - cost.MutationBytesPerSecond;
        var duration = ((((Int128)cost.ReplicatedBytes * 1000) + net - 1) / net) + cost.CatchUpMilliseconds;
        if (duration > long.MaxValue)
            return Rejection.Overflow;
        milliseconds = (long)duration;
        return Rejection.None;
    }

    internal static int Compare(in Candidate a, in Score left, in Candidate b, in Score right)
    {
        var order = left.Settled.CompareTo(right.Settled);
        if (order == 0)
            order = left.Milliseconds.CompareTo(right.Milliseconds);
        if (order == 0)
            order = a.Cost.ReplicatedBytes.CompareTo(b.Cost.ReplicatedBytes);
        if (order == 0)
            order = a.Group.CompareTo(b.Group);
        if (order == 0)
            order = a.Range.CompareTo(b.Range);
        if (order == 0)
            order = string.CompareOrdinal(a.Target, b.Target);
        if (order == 0)
            order = a.Boundary.CompareTo(b.Boundary);
        if (order == 0)
            order = Comparer<RangePlacementKind>.Default.Compare(a.Action, b.Action);
        return order;
    }

    private static Rejection CheckInputs(in RangeCatalogPolicy policy, in Candidate candidate, int noise)
    {
        if (policy.Version != 1 || policy.Revision == 0 || policy.Low <= 0 || policy.Low >= policy.High ||
            policy.High >= Basis || policy.Concurrency is < 1 or > 4 || noise is < 0 or > Basis)
            return Rejection.Invalid;
        if (policy.Paused)
            return Rejection.Paused;
        if (!candidate.Eligible)
            return Rejection.Ineligible;
        var invalid = candidate.Action is not (RangePlacementKind.Leader or RangePlacementKind.Replica or RangePlacementKind.Transfer or
            RangePlacementKind.SplitAndMove or RangePlacementKind.Merge or RangePlacementKind.Colocate) ||
            candidate.Group == Guid.Empty || candidate.Group == Guid.AllBitsSet || candidate.Range == Guid.AllBitsSet ||
            (candidate.Range == Guid.Empty && candidate.Action is not (RangePlacementKind.Leader or RangePlacementKind.Replica)) ||
            string.IsNullOrWhiteSpace(candidate.Target) || candidate.ReclaimedBytes < 0 ||
            (candidate.Action == RangePlacementKind.SplitAndMove) != (candidate.Boundary != 0);
        return invalid switch
        {
            true => Rejection.Invalid,
            false when candidate.Hosts is { Length: > 0 } => Rejection.None,
            _ => Rejection.Missing,
        };
    }

    private static Rejection MeasureHosts(Host[] hosts, out int before, out int peak, out int settled)
    {
        var rejection = Rejection.None;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        before = peak = settled = 0;
        foreach (var host in hosts)
        {
            var reason = !seen.Add(host.Node) ? Rejection.Invalid : Validate(in host);
            if (reason != Rejection.None)
            {
                // Pick the same rejection on permuted reports containing several independent errors.
                if (rejection == Rejection.None || reason < rejection)
                    rejection = reason;
                continue;
            }

            if (!TryWorkingPressure(host.Before, host.Capacity, out var initial) ||
                !TryWorkingPressure(host.Peak, host.Capacity, out var transient) ||
                !TryWorkingPressure(host.Settled, host.Capacity, out var final))
                return Rejection.Invalid;
            before = Math.Max(before, initial);
            peak = Math.Max(peak, transient);
            settled = Math.Max(settled, final);
        }

        return rejection;
    }

    private static Rejection Validate(in Host host)
    {
        if (string.IsNullOrWhiteSpace(host.Node) || !host.Capacity.Positive || !host.Before.Nonnegative ||
            !host.Peak.Nonnegative || !host.Settled.Nonnegative || !host.Background.Nonnegative || host.LagMilliseconds < 0)
            return Rejection.Missing;
        if (!Covers(host.Peak, host.Before) || !Covers(host.Peak, host.Settled) || !Covers(host.Peak, host.Background))
            return Rejection.Invalid;
        if (host.LagMilliseconds > MaximumLagMilliseconds)
            return Rejection.Lag;
        if (!Covers(host.Capacity, host.Peak) || (Int128)host.Peak.Memory * 5 >= (Int128)host.Capacity.Memory * 4 ||
            (Int128)host.Peak.Disk * 5 >= (Int128)host.Capacity.Disk * 4)
            return Rejection.Peak;
        var background = (Int128)host.Background.Cpu * 10 > host.Capacity.Cpu ||
            (Int128)host.Background.Network * 10 > host.Capacity.Network ||
            (Int128)host.Background.Flush * 10 > host.Capacity.Flush;
        return background ? Rejection.Background : Rejection.None;
    }

    private static bool Covers(in RangePlacementResources total, in RangePlacementResources demand) =>
        total.Memory >= demand.Memory && total.Disk >= demand.Disk && total.Cpu >= demand.Cpu &&
        total.Network >= demand.Network && total.Flush >= demand.Flush;

    /// <summary>Absolute projections include in-flight reservations. Background is the optional subset of Peak.</summary>
    /// <param name="Node">The node being evaluated.</param>
    /// <param name="Capacity">The configured resource limit.</param>
    /// <param name="Before">The initial resource usage.</param>
    /// <param name="Peak">The resource estimate during the transition.</param>
    /// <param name="Settled">The resource estimate after cleanup.</param>
    /// <param name="Background">The load from background work.</param>
    /// <param name="LagMilliseconds">The observed lag in milliseconds.</param>
    internal readonly record struct Host(
        string Node,
        RangePlacementResources Capacity,
        RangePlacementResources Before,
        RangePlacementResources Peak,
        RangePlacementResources Settled,
        RangePlacementResources Background,
        long LagMilliseconds);

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct Cost(
        long ReplicatedBytes, long SpareBytesPerSecond, long MutationBytesPerSecond, long CatchUpMilliseconds);

    /// <summary>Eligibility includes ownership, topology, freshness, cooldown, streaks and operator-specific budgets.</summary>
    /// <param name="Action">The requested transition.</param>
    /// <param name="Group">The replica group.</param>
    /// <param name="Range">The range being evaluated.</param>
    /// <param name="Target">The destination of the operation.</param>
    /// <param name="Boundary">The interval boundary.</param>
    /// <param name="Hosts">The hosts considered for placement.</param>
    /// <param name="Cost">The estimated work required.</param>
    /// <param name="ReclaimedBytes">The estimated number of bytes released.</param>
    /// <param name="Eligible">Whether the candidate meets the prerequisites.</param>
    internal readonly record struct Candidate(
        RangePlacementKind Action,
        Guid Group,
        Guid Range,
        string Target,
        ulong Boundary,
        Host[] Hosts,
        Cost Cost,
        long ReclaimedBytes,
        bool Eligible);

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct Score(int Before, int Peak, int Settled, long Milliseconds);
}
