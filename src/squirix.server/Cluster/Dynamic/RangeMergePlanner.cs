using System;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Evaluates one adjacent pair. A colocation proposal has no authority to reserve the later merge.</summary>
internal static class RangeMergePlanner
{
    private const int MinimumColdWindows = 12;
    private const long CooldownMilliseconds = 120_000;
    private const long MaximumAgeMilliseconds = 20_000;
    private const int ConsolidationAllowance = 100;

    internal readonly record struct Request(
        Guid Cluster, ulong Revision, Guid Plan, Guid Attempt, Guid Successor,
        int Before, long TransferBudgetBytes, long TransferBudgetMilliseconds);

    // Consecutive complete ten-second windows at this exact placement. Missing data resets the run.
    internal readonly record struct Observation(
        RangeRoute Route, ulong Configuration, ulong Revision, long AgeMilliseconds,
        bool Complete, int ColdWindows, long SinceChangeMilliseconds, int Pressure);

    internal readonly record struct TransferCost(
        long ReplicatedBytes, long SpareBytesPerSecond, long MutationBytesPerSecond, long CatchUpMilliseconds);

    // Projected pressure is in basis points. Headroom covers every host at peak, including concurrent reservations.
    internal readonly record struct Projection(
        ulong Revision, Guid Left, Guid Right, long AgeMilliseconds, Guid Owner, bool CompatibleHistory, bool Headroom, int Peak, int Settled,
        long ReclaimedBytes, TransferCost Cost);

    internal enum Result
    {
        Unavailable,
        Stale,
        Invalid,
        Paused,
        NotCold,
        Conflict,
        Infeasible,
        Overflow,
        Colocate,
        Merge,
    }

    internal static Result Plan(CatalogCheckpoint state, Request request, Observation left, Observation right,
        ReadOnlySpan<Projection> projections, out RangeCatalogCommand? reservation)
    {
        reservation = null;
        if (state.ClusterId != request.Cluster || state.Revision != request.Revision ||
            state.Ranges is not { Revision: > 0 } ranges || !Current(left) || !Current(right))
            return Result.Stale;

        var policy = ranges.Metadata.Policy;
        if (policy.Version != 1 || policy.Paused || policy.ObserveOnly)
            return Result.Paused;
        if (request.Plan == Guid.Empty || request.Attempt == Guid.Empty || request.Successor == Guid.Empty ||
            left.Route.End != right.Route.Start || left.Route.Id == right.Route.Id || request.Before < 0 ||
            request.TransferBudgetBytes < 0 || request.TransferBudgetMilliseconds < 0 || projections.Length > 2)
            return Result.Invalid;
        if (state.Revision == ulong.MaxValue || left.Route.Epoch == ulong.MaxValue || right.Route.Epoch == ulong.MaxValue)
            return Result.Overflow;
        if (!Cold(left) || !Cold(right))
            return Result.NotCold;

        // A transfer reserves only its moving parent. Its stationary neighbor must also be free at selection time.
        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (overlay.Parent == left.Route.Id || overlay.Parent == right.Route.Id)
                return Result.Conflict;
        }
        foreach (var decision in ranges.Metadata.Decisions)
        {
            if (decision.Released == 0 &&
                (decision.Change.Parents.AsSpan().Contains(left.Route) || decision.Change.Parents.AsSpan().Contains(right.Route) ||
                 decision.Change.Successors.AsSpan().Contains(left.Route) || decision.Change.Successors.AsSpan().Contains(right.Route)))
                return Result.Conflict;
        }

        bool colocated = left.Route.Owner == right.Route.Owner;
        if (projections.Length == 2 && projections[0].Owner == projections[1].Owner)
            return Result.Invalid;
        (int Pressure, long Milliseconds, long Bytes, Guid Owner) best = default;
        var result = Result.Infeasible;
        foreach (var projection in projections)
        {
            if (projection.Revision != request.Revision || projection.Left != left.Route.Id || projection.Right != right.Route.Id ||
                projection.AgeMilliseconds is < 0 or > MaximumAgeMilliseconds)
                return Result.Stale;
            if (projection.Owner != left.Route.Owner && projection.Owner != right.Route.Owner)
                return Result.Invalid;
        }

        foreach (var projection in projections)
        {
            if (!projection.CompatibleHistory || !projection.Headroom || projection.ReclaimedBytes <= 0 ||
                projection.Settled < 0 || projection.Settled >= policy.Low || projection.Peak >= policy.High ||
                projection.Peak < Math.Max(request.Before, projection.Settled) || projection.Settled - request.Before > ConsolidationAllowance)
                continue;

            long milliseconds = 0;
            RangeChange change;
            if (colocated)
            {
                if (projection.Cost != default || left.Configuration != right.Configuration)
                    continue;
                var successor = left.Route with
                {
                    Id = request.Successor,
                    End = right.Route.End,
                    Epoch = Math.Max(left.Route.Epoch, right.Route.Epoch) + 1,
                };
                change = new(request.Plan, request.Attempt, left.Configuration, left.Configuration, [left.Route, right.Route], [successor]);
            }
            else
            {
                var (moving, stationary) = projection.Owner == left.Route.Owner ? (right, left) : (left, right);
                if (moving.Route.Epoch == ulong.MaxValue - 1 || !Fits(request, projection.Cost, out milliseconds))
                    continue;

                var successor = moving.Route with { Id = request.Successor, Owner = stationary.Route.Owner, Epoch = moving.Route.Epoch + 1 };
                change = new(request.Plan, request.Attempt, moving.Configuration, stationary.Configuration, [moving.Route], [successor]);
            }

            var rank = (projection.Settled, milliseconds, projection.Cost.ReplicatedBytes, projection.Owner);
            if (reservation != null && rank.CompareTo(best) >= 0)
                continue;

            var command = new RangeCatalogCommand(RangeCatalogAction.Reserve, request.Revision, change);
            if (RangeDecisionLedger.Apply(state, command, request.Revision + 1, 1).Revision == request.Revision)
            {
                if (reservation == null)
                    result = Result.Unavailable;
                continue;
            }

            best = rank;
            reservation = command;
            result = colocated ? Result.Merge : Result.Colocate;
        }

        return result;

        bool Current(Observation sample) =>
            sample.Revision == request.Revision && sample.Configuration != 0 &&
            sample.AgeMilliseconds is >= 0 and <= MaximumAgeMilliseconds && ranges.Routes.AsSpan().Contains(sample.Route);

        bool Cold(Observation sample) =>
            sample.Complete && sample.ColdWindows >= MinimumColdWindows && sample.SinceChangeMilliseconds >= CooldownMilliseconds &&
            sample.Pressure >= 0 && sample.Pressure < policy.Low;
    }

    private static bool Fits(Request request, TransferCost cost, out long milliseconds)
    {
        milliseconds = 0;
        if (cost.ReplicatedBytes < 0 || cost.ReplicatedBytes > request.TransferBudgetBytes || request.TransferBudgetMilliseconds <= 0 ||
            cost.MutationBytesPerSecond < 0 || cost.SpareBytesPerSecond <= cost.MutationBytesPerSecond || cost.CatchUpMilliseconds < 0)
            return false;

        var rate = (UInt128)(cost.SpareBytesPerSecond - cost.MutationBytesPerSecond);
        var duration = ((UInt128)cost.ReplicatedBytes * 1000 + rate - 1) / rate + (UInt128)cost.CatchUpMilliseconds;
        if (duration > (UInt128)request.TransferBudgetMilliseconds)
            return false;
        milliseconds = (long)duration;
        return true;
    }
}
