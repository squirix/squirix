using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    internal async Task<RangeBatchFrontier> PlanBatchAsync(RangeTransferIdentity id, int maximumKeys, int byteBudget, CancellationToken token)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || id.Cluster != _cluster || id.Parent.Owner != _group || Volatile.Read(ref _applying) || prefix.Image.Configuration != id.SourceConfiguration ||
            !prefix.Image.Owned.AsSpan().Contains(id.Parent) || !Planning.CanPlan(_catalog(), id))
        {
            _payload.Events?.Deferred(id, "prefix");
            throw ServerOpContract.SlotTransferInProgress();
        }

        using var permit = Work.AcquirePlan(out var pressure);
        if (permit == null)
        {
            _payload.Events?.Deferred(id, "admission", in pressure);
            throw ServerOpContract.SlotTransferInProgress();
        }

        if (pressure.Pressure != HandoffPressure.None)
        {
            maximumKeys = Math.Min(maximumKeys, CatalogHandoffThrottle.MinimumKeys);
            byteBudget = Math.Min(byteBudget, CatalogHandoffThrottle.MinimumBytes);
            _payload.Events?.Observe(id, "limited-plan-budget", maximumKeys, byteBudget);
        }

        RangeBatchFrontier frontier;
        try
        {
            frontier = await _payload.PlanBatchAsync(id, prefix.Image, maximumKeys, byteBudget, token).ConfigureAwait(false);
        }
        catch (ServerCallException)
        {
            _payload.Events?.Deferred(id, "inventory");
            throw;
        }

        // This is a cursor hint only. The export enumerates the exact interval again after freeze.
        if (!SameControl(prefix) || !Planning.CanPlan(_catalog(), id))
        {
            _payload.Events?.Deferred(id, "control-changed");
            throw ServerOpContract.SlotTransferInProgress();
        }

        if (Work.PlanningBlocked(out var current))
        {
            _payload.Events?.Deferred(id, "pressure-after-inventory", in current);
            throw ServerOpContract.SlotTransferInProgress();
        }

        return frontier;
    }

    internal static class Planning
    {
        internal static bool CanPlan(CatalogCheckpoint? catalog, RangeTransferIdentity id)
        {
            if (catalog?.Ranges is not { Revision: > 0 } ranges || catalog.Groups == null || catalog.ClusterId != id.Cluster || !id.IsValid() || id.Through != null ||
                id.End != id.Parent.End || !ranges.Routes.AsSpan().Contains(id.Parent) || id.Parent.Epoch == ulong.MaxValue ||
                ranges.Metadata.Policy is { Paused: true } or { ObserveOnly: true } || ranges.Metadata.Budget?.AllowsTransfer(catalog, id.Parent.Owner, id.Target) != true ||
                RangeGroupLifecycle.IsDraining(catalog, id.Target) || !Ready(id.Parent.Owner, id.SourceConfiguration) || !Ready(id.Target, id.TargetConfiguration))
                return false;

            if (ranges.Metadata.Expansion is { Completed: 0 } expansion && (expansion.Plan != id.Plan || expansion.ExportFailures(ranges.Metadata) >= 2 ||
                                                                            ranges.Metadata.Policy.Execution is not { Split: true, Transfer: true }))
                return false;

            if (id.Start != id.Parent.Start)
                return ranges.Metadata.Expansion?.CanPlanSuffix(catalog, id) == true && Available(ranges.Metadata.Decisions.AsSpan(), id);

            var proposed = new RangeChange(
                id.Plan,
                id.Attempt,
                id.SourceConfiguration,
                id.TargetConfiguration,
                [id.Parent],
                [id.Parent with { Owner = id.Target }])
            { After = id.After };
            return RangeBatchLedger.CanContinue(ranges.Metadata, proposed) && Available(ranges.Metadata.Decisions.AsSpan(), id);

            bool Ready(Guid group, ulong configuration)
            {
                return catalog.Groups.FindPlacement(group) is { Proof: { } proof, Learner: not { Promotion: null } } placement && !RangeGroupLifecycle.IsRetired(catalog, group) &&
                       (placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex) == configuration;
            }
        }

        private static bool Available(ReadOnlySpan<RangeDecision> decisions, RangeTransferIdentity id)
        {
            foreach (var item in decisions)
            {
                if (item.Change.Attempt == id.Attempt)
                    return false;
                if (item.Released != 0)
                    continue;
                foreach (var parent in item.Change.Parents)
                {
                    if (parent.Id == id.Parent.Id)
                        return false;
                }
            }

            return true;
        }
    }
}
