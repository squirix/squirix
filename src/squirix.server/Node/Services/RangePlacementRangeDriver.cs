using System;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;
using static Squirix.Server.Cluster.Dynamic.RangePlacementProgress;

namespace Squirix.Server.Node.Services;

/// <summary>Converts one accepted proposal into a normal reservation. Every retry starts at the applied catalog.</summary>
internal static class RangePlacementRangeDriver
{
    // Missing evidence means wait. A complete window can withdraw only an unreserved transfer.
    internal static bool? StillUseful(CatalogCheckpoint state, RangePlacementIntent intent, RangeObservation[] windows, TimeProvider clock)
    {
        try
        {
            if (Resolve(state, intent, out var child) != Step.Transfer ||
                !RangeObservationSet.Valid(state, windows, clock))
                return null;
            foreach (var window in windows)
            {
                var elapsed = clock.GetElapsedTime(window.Demand.Started, window.Demand.Ended);
                if (window.Storage == null || elapsed < RangeSamplingPolicy.Duration || elapsed >= RangeSamplingPolicy.MaximumAge)
                    return null;
                foreach (var observed in window.Demand.Rows)
                {
                    if (observed.Refusals != 0 || observed.Failures != 0 || observed.Ambiguous != 0)
                        return null;
                }
            }

            var frame = new RangePlacementFrame();
            var target = Guid.ParseExact(intent.Target, "N");
            if (!frame.TryLoad(state, windows) || frame.Leader(intent.Group) is not { } source ||
                frame.Leader(target) is not { } destination || !frame.TrySize(source, intent.Group, child.Id, clock, out long size))
                return null;

            var row = frame.Demand(intent.Group, child.Id);
            bool colocate = intent.Kind == RangePlacementKind.Colocate;
            if (colocate)
            {
                if (!Quiet(row) || !Quiet(frame.Demand(target, intent.Neighbor)))
                    return false;
            }
            else
            {
                if (row == null || row.Completed == 0)
                    return false;
                if (row.Completed < RangeSamplingPolicy.MinimumRequests)
                    return null;
                if (source == destination)
                    return false;
            }

            var directory = state.Groups!;
            var hosts = frame.Project(source, destination, colocate ? default : frame.Leadership(source, intent.Group, child.Id),
                directory.FindPlacement(intent.Group)!.EffectiveVoters.AsSpan(),
                directory.FindPlacement(target)!.EffectiveVoters.AsSpan(),
                size, frame.Mutations(source, intent.Group, child.Id), out var cost, intent.Group);
            var move = new RangePlacementScoring.Candidate(colocate ? RangePlacementKind.Colocate : RangePlacementKind.Transfer, intent.Group, child.Id,
                intent.Target, 0, hosts, cost, colocate ? RangeCatalogCodec.Width : 0, true);
            var result = RangePlacementScoring.Evaluate(state.Ranges!.Metadata.Policy, move, 200, out var score);
            return result == RangePlacementScoring.Rejection.None &&
                (colocate || score.Before - score.Settled > Math.Abs(intent.Before - score.Before));
        }
        catch (OverflowException)
        {
            return null;
        }

        static bool Quiet(RangeDemand? row) => row == null || row is
            { Completed: 0, ReplicaWrites: 0, Expirations: 0, Evictions: 0, Refusals: 0, Failures: 0, Ambiguous: 0 };
    }

    internal static CatalogLogCommand? Withdraw(CatalogCheckpoint state, RangePlacementIntent intent) =>
        Resolve(state, intent, out _) == Step.Transfer
            ? new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.PlacementIntent,
                null, null, null, Intent: new RangePlacementIntentCommand(state.Revision, intent, Complete: true, WithdrawTransfer: true))
            : null;

    internal static RangeTransferIdentity? Fresh(CatalogCheckpoint state)
    {
        if (state.Ranges?.Metadata.Placement.Pending is not { } intent ||
            Resolve(state, intent, out var route) != Step.Transfer)
            return null;

        var target = Guid.ParseExact(intent.Target, "N");
        var id = new RangeTransferIdentity(state.ClusterId, intent.Id, Guid.NewGuid(), route, route.Start, route.End,
            target, RangeDecisionLedger.Configuration(state, route.Owner), RangeDecisionLedger.Configuration(state, target), null, null);
        return RangeParticipant.CanPlan(state, id) ? id : null;
    }

    internal static CatalogLogCommand? Next(CatalogCheckpoint state, RangePlacementIntent intent)
    {
        var step = Resolve(state, intent, out var parent);
        if (step == Step.Close)
            return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.PlacementIntent,
                null, null, null, Intent: new RangePlacementIntentCommand(state.Revision, intent, Complete: true));

        if (step != Step.Geometry)
            return null;

        var configuration = RangeDecisionLedger.Configuration(state, parent.Owner);
        RangeChange change;
        if (intent.Kind == RangePlacementKind.Merge)
        {
            var neighbor = state.Ranges!.Routes.AsSpan();
            int i = 0;
            while (i < neighbor.Length && neighbor[i].Id != intent.Neighbor)
                i++;
            if (i == neighbor.Length)
                return null;
            var (left, right) = parent.Start < neighbor[i].Start ? (parent, neighbor[i]) : (neighbor[i], parent);
            var merged = left with { Id = Guid.NewGuid(), Epoch = Math.Max(left.Epoch, right.Epoch) + 1, End = right.End };
            change = new(intent.Id, Guid.NewGuid(), configuration, configuration, [left, right], [merged]);
        }
        else
        {
            var left = parent with { Id = Guid.NewGuid(), Epoch = parent.Epoch + 1, End = intent.Boundary };
            var right = parent with { Id = Guid.NewGuid(), Epoch = parent.Epoch + 1, Start = intent.Boundary };
            change = new(intent.Id, Guid.NewGuid(), configuration, configuration, [parent], [left, right]);
        }

        return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range,
            null, null, null, Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
    }
}
