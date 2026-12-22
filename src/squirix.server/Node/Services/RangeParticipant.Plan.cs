using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    internal static bool CanPlan(CatalogCheckpoint? catalog, RangeTransferIdentity id)
    {
        if (catalog?.Ranges is not { Revision: > 0 } ranges || catalog.Groups == null || catalog.ClusterId != id.Cluster ||
            !id.IsValid() || id.Through != null || id.Start != id.Parent.Start || id.End != id.Parent.End ||
            !ranges.Routes.AsSpan().Contains(id.Parent) || id.Parent.Epoch == ulong.MaxValue ||
            ranges.Metadata.Policy is { Paused: true } or { ObserveOnly: true } ||
            ranges.Metadata.Budget?.AllowsTransfer(catalog, id.Parent.Owner, id.Target) != true || RangeGroupLifecycle.IsDraining(catalog, id.Target) ||
            !Ready(id.Parent.Owner, id.SourceConfiguration) || !Ready(id.Target, id.TargetConfiguration))
            return false;

        if (ranges.Metadata.Expansion is { Completed: 0 } expansion &&
            (expansion.Plan != id.Plan || expansion.ExportFailures(ranges.Metadata) >= 2 ||
                ranges.Metadata.Policy.Execution is not { Split: true, Transfer: true }))
            return false;

        var proposed = new RangeChange(id.Plan, id.Attempt, id.SourceConfiguration, id.TargetConfiguration,
            [id.Parent], [id.Parent with { Owner = id.Target }]) { After = id.After };
        if (!RangeBatchLedger.CanContinue(ranges.Metadata, proposed))
            return false;

        foreach (var item in ranges.Metadata.Decisions)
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

        bool Ready(Guid group, ulong configuration) =>
            catalog.Groups.FindPlacement(group) is { Proof: { } proof, Learner: not { Promotion: null } } placement &&
            !RangeGroupLifecycle.IsRetired(catalog, group) &&
            (placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex) == configuration;
    }

    internal async Task<RangeBatchFrontier> PlanBatchAsync(RangeTransferIdentity id, int maximumKeys, int byteBudget, CancellationToken token)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || id.Cluster != _cluster || id.Parent.Owner != _group || Volatile.Read(ref _applying) ||
            prefix.Image.Configuration != id.SourceConfiguration || !prefix.Image.Owned.AsSpan().Contains(id.Parent) ||
            !CanPlan(_catalog(), id))
            throw ServerOpContract.SlotTransferInProgress();

        using var permit = Work.TryPlan() ?? throw ServerOpContract.SlotTransferInProgress();
        var frontier = await _payload.PlanBatchAsync(id, prefix.Image, maximumKeys, byteBudget, token).ConfigureAwait(false);
        // This is a cursor hint only. The export enumerates the exact interval again after freeze.
        if (!SameControl(prefix) || !CanPlan(_catalog(), id))
            throw ServerOpContract.SlotTransferInProgress();

        return frontier;
    }
}
