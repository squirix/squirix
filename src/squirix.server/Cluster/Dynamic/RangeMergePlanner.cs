using System;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Evaluates one adjacent pair. A colocation proposal has no authority to reserve the later merge.</summary>
internal static class RangeMergePlanner
{
    private const int MinimumColdWindows = 12;
    private const long CooldownMilliseconds = 120_000;
    private const long MaximumAgeMilliseconds = 20_000;
    private const int ConsolidationAllowance = 100;

    internal enum Result
    {
        /// <summary>The required state is unavailable.</summary>
        Unavailable = 0,

        /// <summary>The observation no longer matches the current state.</summary>
        Stale = 1,

        /// <summary>The input does not satisfy the required invariants.</summary>
        Invalid = 2,

        /// <summary>The policy has paused placement.</summary>
        Paused = 3,

        /// <summary>The observed load is too high for consolidation.</summary>
        NotCold = 4,

        /// <summary>Another operation conflicts with this move.</summary>
        Conflict = 5,

        /// <summary>No eligible placement satisfies the constraints.</summary>
        Infeasible = 6,

        /// <summary>The calculation exceeded its representable range.</summary>
        Overflow = 7,

        /// <summary>Place the ranges on the same group.</summary>
        Colocate = 8,

        /// <summary>Combine adjacent ranges.</summary>
        Merge = 9,
    }

    internal static Result Plan(
        CatalogCheckpoint state,
        in Request request,
        in Observation left,
        in Observation right,
        ReadOnlySpan<Projection> projections,
        out RangeCatalogCommand? reservation)
    {
        reservation = null;
        var status = Validate(state, in request, in left, in right, projections);
        if (status != Result.Merge)
            return status;

        var policy = state.Ranges!.Metadata.Policy;
        var colocated = left.Route.Owner == right.Route.Owner;
        (int Pressure, long Milliseconds, long Bytes, Guid Owner) best = default;
        var result = Result.Infeasible;
        foreach (ref readonly var projection in projections)
        {
            if (!FitsPressure(in projection, policy.Low, policy.High, request.Before))
                continue;

            var change = Propose(in request, in left, in right, in projection, colocated, out var milliseconds);
            if (change == null)
                continue;

            var rank = (projection.Settled, milliseconds, projection.Cost.ReplicatedBytes, projection.Owner);
            if (reservation != null && rank.CompareTo(best) >= 0)
                continue;

            var command = new RangeCatalogCommand(RangeCatalogAction.Reserve, request.Revision, change);
            if (RangeDecisionLedger.Apply(state, command, request.Revision + 1, 1).Revision == request.Revision)
            {
                result = UnavailableUnlessReserved(reservation, result);
                continue;
            }

            best = rank;
            reservation = command;
            result = colocated ? Result.Merge : Result.Colocate;
        }

        return result;
    }

    private static Result UnavailableUnlessReserved(RangeCatalogCommand? reservation, Result result) =>
        reservation == null ? Result.Unavailable : result;

    private static bool FitsPressure(in Projection projection, int low, int high, int before) =>
        projection.CompatibleHistory && projection.Headroom && projection.ReclaimedBytes > 0 &&
        projection.Settled >= 0 && projection.Settled < low && projection.Peak < high &&
        projection.Peak >= Math.Max(before, projection.Settled) && projection.Settled - before <= ConsolidationAllowance;

    private static Result Validate(
        CatalogCheckpoint state,
        in Request request,
        in Observation left,
        in Observation right,
        ReadOnlySpan<Projection> projections)
    {
        if (state.ClusterId != request.Cluster || state.Revision != request.Revision ||
            state.Ranges is not { Revision: > 0 } ranges || !Current(in left, in request, ranges) || !Current(in right, in request, ranges))
            return Result.Stale;

        var policy = ranges.Metadata.Policy;
        if (policy.Version != 1 || policy.Paused || policy.ObserveOnly)
            return Result.Paused;
        if (request.PlanId == Guid.Empty || request.Attempt == Guid.Empty || request.Successor == Guid.Empty ||
            left.Route.End != right.Route.Start || left.Route.Id == right.Route.Id || request.Before < 0 ||
            request.TransferBudgetBytes < 0 || request.TransferBudgetMilliseconds < 0 || projections.Length > 2)
            return Result.Invalid;
        if (state.Revision == ulong.MaxValue || left.Route.Epoch == ulong.MaxValue || right.Route.Epoch == ulong.MaxValue)
            return Result.Overflow;
        if (!Cold(in left, policy.Low) || !Cold(in right, policy.Low))
            return Result.NotCold;

        var conflict = Conflicts(ranges.Metadata, in left, in right);
        return conflict ? Result.Conflict : ValidateProjections(in request, in left, in right, projections);
    }

    private static bool Current(in Observation sample, in Request request, RangeCatalogState ranges) =>
        sample.Revision == request.Revision && sample.Configuration != 0 &&
        sample.AgeMilliseconds is >= 0 and <= MaximumAgeMilliseconds && ranges.Routes.AsSpan().Contains(sample.Route);

    private static bool Cold(in Observation sample, int low) =>
        sample.Complete && sample.ColdWindows >= MinimumColdWindows && sample.SinceChangeMilliseconds >= CooldownMilliseconds &&
        sample.Pressure >= 0 && sample.Pressure < low;

    private static bool Conflicts(RangeCatalogMetadata metadata, in Observation left, in Observation right)
    {
        // A transfer reserves only its moving parent. Its stationary neighbor must also be free at selection time.
        foreach (var overlay in metadata.Overlays)
        {
            if (overlay.Parent == left.Route.Id || overlay.Parent == right.Route.Id)
                return true;
        }

        foreach (var decision in metadata.Decisions)
        {
            if (decision.Released == 0 &&
                (decision.Change.Parents.AsSpan().Contains(left.Route) || decision.Change.Parents.AsSpan().Contains(right.Route) ||
                 decision.Change.Successors.AsSpan().Contains(left.Route) || decision.Change.Successors.AsSpan().Contains(right.Route)))
                return true;
        }

        return false;
    }

    private static Result ValidateProjections(in Request request, in Observation left, in Observation right, ReadOnlySpan<Projection> projections)
    {
        if (projections.Length == 2 && projections[0].Owner == projections[1].Owner)
            return Result.Invalid;

        foreach (var projection in projections)
        {
            if (projection.Revision != request.Revision || projection.Left != left.Route.Id || projection.Right != right.Route.Id ||
                projection.AgeMilliseconds is < 0 or > MaximumAgeMilliseconds)
                return Result.Stale;
            if (projection.Owner != left.Route.Owner && projection.Owner != right.Route.Owner)
                return Result.Invalid;
        }

        return Result.Merge;
    }

    private static RangeChange? Propose(
        in Request request,
        in Observation left,
        in Observation right,
        in Projection projection,
        bool colocated,
        out long milliseconds)
    {
        milliseconds = 0;
        if (colocated)
        {
            if (projection.Cost != default || left.Configuration != right.Configuration)
                return null;
            var merged = left.Route with
            {
                Id = request.Successor,
                End = right.Route.End,
                Epoch = Math.Max(left.Route.Epoch, right.Route.Epoch) + 1,
            };
            return new RangeChange(request.PlanId, request.Attempt, left.Configuration, left.Configuration, [left.Route, right.Route], [merged]);
        }

        var (moving, stationary) = projection.Owner == left.Route.Owner ? (right, left) : (left, right);
        if (moving.Route.Epoch == ulong.MaxValue - 1 || !Fits(in request, projection.Cost, out milliseconds))
            return null;

        var successor = moving.Route with { Id = request.Successor, Owner = stationary.Route.Owner, Epoch = moving.Route.Epoch + 1 };
        return new RangeChange(request.PlanId, request.Attempt, moving.Configuration, stationary.Configuration, [moving.Route], [successor]);
    }

    private static bool Fits(in Request request, in TransferCost cost, out long milliseconds)
    {
        milliseconds = 0;
        if (cost.ReplicatedBytes < 0 || cost.ReplicatedBytes > request.TransferBudgetBytes || request.TransferBudgetMilliseconds <= 0 ||
            cost.MutationBytesPerSecond < 0 || cost.SpareBytesPerSecond <= cost.MutationBytesPerSecond || cost.CatchUpMilliseconds < 0)
            return false;

        var rate = (UInt128)(cost.SpareBytesPerSecond - cost.MutationBytesPerSecond);
        var duration = ((((UInt128)cost.ReplicatedBytes * 1000) + rate - 1) / rate) + (UInt128)cost.CatchUpMilliseconds;
        if (duration > (UInt128)request.TransferBudgetMilliseconds)
            return false;
        milliseconds = (long)duration;
        return true;
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct Request(
        Guid Cluster,
        ulong Revision,
        Guid PlanId,
        Guid Attempt,
        Guid Successor,
        int Before,
        long TransferBudgetBytes,
        long TransferBudgetMilliseconds);

    /// <summary>Consecutive complete ten-second windows at this exact placement. Missing data resets the run.</summary>
    /// <param name="Route">The range and its current owner.</param>
    /// <param name="Configuration">The expected membership configuration.</param>
    /// <param name="Revision">The catalog revision used by the caller.</param>
    /// <param name="AgeMilliseconds">The age of the observation in milliseconds.</param>
    /// <param name="Complete">Whether all required observations are present.</param>
    /// <param name="ColdWindows">The number of consecutive low-demand windows.</param>
    /// <param name="SinceChangeMilliseconds">Milliseconds since the last placement change.</param>
    /// <param name="Pressure">The observed resource pressure.</param>
    internal readonly record struct Observation(
        RangeRoute Route,
        ulong Configuration,
        ulong Revision,
        long AgeMilliseconds,
        bool Complete,
        int ColdWindows,
        long SinceChangeMilliseconds,
        int Pressure);

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct TransferCost(
        long ReplicatedBytes, long SpareBytesPerSecond, long MutationBytesPerSecond, long CatchUpMilliseconds);

    /// <summary>Projected pressure is in basis points. Headroom covers every host at peak, including concurrent reservations.</summary>
    /// <param name="Revision">The catalog revision used by the caller.</param>
    /// <param name="Left">The left operand.</param>
    /// <param name="Right">The right operand.</param>
    /// <param name="AgeMilliseconds">The age of the observation in milliseconds.</param>
    /// <param name="Owner">The group responsible for the range.</param>
    /// <param name="CompatibleHistory">Whether both histories permit consolidation.</param>
    /// <param name="Headroom">The remaining resource budget.</param>
    /// <param name="Peak">The resource estimate during the transition.</param>
    /// <param name="Settled">The resource estimate after cleanup.</param>
    /// <param name="ReclaimedBytes">The estimated number of bytes released.</param>
    /// <param name="Cost">The estimated work required.</param>
    internal readonly record struct Projection(
        ulong Revision,
        Guid Left,
        Guid Right,
        long AgeMilliseconds,
        Guid Owner,
        bool CompatibleHistory,
        bool Headroom,
        int Peak,
        int Settled,
        long ReclaimedBytes,
        TransferCost Cost);
}
