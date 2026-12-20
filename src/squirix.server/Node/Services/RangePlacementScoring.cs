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

    // Absolute projections include in-flight reservations. Background is the optional subset of Peak.
    internal readonly record struct Host(
        string Node, RangePlacementResources Capacity, RangePlacementResources Before, RangePlacementResources Peak,
        RangePlacementResources Settled, RangePlacementResources Background, long LagMilliseconds);

    internal readonly record struct Cost(
        long ReplicatedBytes, long SpareBytesPerSecond, long MutationBytesPerSecond, long CatchUpMilliseconds);

    // Eligibility includes ownership, topology, freshness, cooldown, streaks and operator-specific budgets.
    internal readonly record struct Candidate(
        RangePlacementKind Action, Guid Group, Guid Range, string Target, ulong Boundary, Host[] Hosts,
        Cost Cost, long ReclaimedBytes, bool Eligible);

    internal readonly record struct Score(int Before, int Peak, int Settled, long Milliseconds);

    internal enum Rejection
    {
        None,
        Invalid,
        Paused,
        Ineligible,
        Missing,
        Lag,
        Peak,
        Background,
        Nonconvergent,
        Overflow,
        NotHot,
        InsufficientGain,
        Consolidation,
    }

    internal static bool TryPressure(RangePlacementResources demand, RangePlacementResources capacity, out int pressure)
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

    // Pressure is relative to sustainable space. Peak admission below still uses the full
    // physical limits, so the high watermark can trigger before the recovery reserve is touched.
    internal static bool TryWorkingPressure(RangePlacementResources demand, RangePlacementResources capacity, out int pressure) =>
        TryPressure(demand, capacity with
        {
            Memory = (long)((Int128)capacity.Memory * 4 / 5),
            Disk = (long)((Int128)capacity.Disk * 4 / 5),
        }, out pressure);

    internal static Rejection Evaluate(RangeCatalogPolicy policy, Candidate candidate, int noise, out Score score)
    {
        score = default;
        if (policy.Version != 1 || policy.Revision == 0 || policy.Low <= 0 || policy.Low >= policy.High ||
            policy.High >= Basis || policy.Concurrency is < 1 or > 4 || noise is < 0 or > Basis)
            return Rejection.Invalid;
        if (policy.Paused)
            return Rejection.Paused;
        if (!candidate.Eligible)
            return Rejection.Ineligible;
        if (candidate.Action is not (RangePlacementKind.Leader or RangePlacementKind.Replica or RangePlacementKind.Transfer or
            RangePlacementKind.SplitAndMove or RangePlacementKind.Merge or RangePlacementKind.Colocate) ||
            candidate.Group == Guid.Empty || candidate.Group == Guid.AllBitsSet || candidate.Range == Guid.AllBitsSet ||
            (candidate.Range == Guid.Empty && candidate.Action is not (RangePlacementKind.Leader or RangePlacementKind.Replica)) ||
            string.IsNullOrWhiteSpace(candidate.Target) || candidate.ReclaimedBytes < 0 ||
            (candidate.Action == RangePlacementKind.SplitAndMove) != (candidate.Boundary != 0))
            return Rejection.Invalid;
        if (candidate.Hosts is not { Length: > 0 })
            return Rejection.Missing;

        var rejection = Movement(candidate.Action, candidate.Cost, out long milliseconds);
        if (rejection != Rejection.None)
            return rejection;

        var seen = new HashSet<string>(StringComparer.Ordinal);
        int before = 0, peak = 0, settled = 0;
        foreach (var host in candidate.Hosts)
        {
            var reason = !seen.Add(host.Node) ? Rejection.Invalid : Validate(host);
            if (reason != Rejection.None)
            {
                // Pick the same rejection on permuted reports containing several independent errors.
                if (rejection == Rejection.None || reason < rejection)
                    rejection = reason;
                continue;
            }

            if (!TryWorkingPressure(host.Before, host.Capacity, out int initial) ||
                !TryWorkingPressure(host.Peak, host.Capacity, out int transient) ||
                !TryWorkingPressure(host.Settled, host.Capacity, out int final))
                return Rejection.Invalid;
            before = Math.Max(before, initial);
            peak = Math.Max(peak, transient);
            settled = Math.Max(settled, final);
        }

        if (rejection != Rejection.None)
            return rejection;

        score = new(before, peak, settled, milliseconds);
        if (candidate.Action is RangePlacementKind.Merge or RangePlacementKind.Colocate)
        {
            return candidate.ReclaimedBytes > 0 && before < policy.Low && settled < policy.Low &&
                peak < policy.High && settled - before <= ConsolidationAllowance
                ? Rejection.None : Rejection.Consolidation;
        }

        if (before < policy.High)
            return Rejection.NotHot;
        return before - settled > Math.Max(MinimumGain, noise) ? Rejection.None : Rejection.InsufficientGain;
    }

    /// <summary>Returns the selected candidate index or -1 for no action. The noise band is anchored to the global optimum.</summary>
    internal static int Choose(RangeCatalogPolicy policy, ReadOnlySpan<Candidate> candidates, int noise)
    {
        int best = -1, leader = -1;
        Score optimum = default, leadership = default;
        for (int i = 0; i < candidates.Length; i++)
        {
            var candidate = candidates[i];
            if (Evaluate(policy, candidate, noise, out var score) != Rejection.None)
                continue;
            if (best < 0 || Compare(candidate, score, candidates[best], optimum) < 0)
            {
                best = i;
                optimum = score;
            }

            if (candidate.Action == RangePlacementKind.Leader &&
                (leader < 0 || Compare(candidate, score, candidates[leader], leadership) < 0))
            {
                leader = i;
                leadership = score;
            }
        }

        if (leader >= 0 && leadership.Settled - optimum.Settled <= Math.Max(NoiseFloor, noise) &&
            (optimum.Milliseconds > 0 || candidates[best].Cost.ReplicatedBytes > 0))
            return leader;
        return best;
    }

    private static Rejection Validate(Host host)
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
        if ((Int128)host.Background.Cpu * 10 > host.Capacity.Cpu ||
            (Int128)host.Background.Network * 10 > host.Capacity.Network ||
            (Int128)host.Background.Flush * 10 > host.Capacity.Flush)
            return Rejection.Background;
        return Rejection.None;
    }

    private static bool Covers(RangePlacementResources total, RangePlacementResources demand) =>
        total.Memory >= demand.Memory && total.Disk >= demand.Disk && total.Cpu >= demand.Cpu &&
        total.Network >= demand.Network && total.Flush >= demand.Flush;

    internal static Rejection Movement(RangePlacementKind action, Cost cost, out long milliseconds)
    {
        milliseconds = 0;
        if (action is RangePlacementKind.Leader or RangePlacementKind.Merge)
            return cost == default ? Rejection.None : Rejection.Invalid;
        if (cost.ReplicatedBytes < 0 || cost.MutationBytesPerSecond < 0 || cost.CatchUpMilliseconds < 0 ||
            cost.SpareBytesPerSecond <= 0)
            return Rejection.Missing;
        if (cost.MutationBytesPerSecond >= cost.SpareBytesPerSecond)
            return Rejection.Nonconvergent;

        long net = cost.SpareBytesPerSecond - cost.MutationBytesPerSecond;
        var duration = (((Int128)cost.ReplicatedBytes * 1000) + net - 1) / net + cost.CatchUpMilliseconds;
        if (duration > long.MaxValue)
            return Rejection.Overflow;
        milliseconds = (long)duration;
        return Rejection.None;
    }

    internal static int Compare(Candidate a, Score left, Candidate b, Score right)
    {
        int order = left.Settled.CompareTo(right.Settled);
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
            order = a.Action.CompareTo(b.Action);
        return order;
    }
}
