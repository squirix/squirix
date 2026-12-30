using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangePlacementWorker
{
    internal static CommandResult EvaluatePlacement(CatalogCheckpoint applied, RangeCatalogCommand update, ulong index)
    {
        bool changed;
        if (update.Policy is { } desired)
        {
            var policy = applied.Ranges!.Metadata.Policy;
            var matches = policy.Revision > update.ExpectedRevision && policy == desired with { Revision = policy.Revision };
            changed = matches && policy.Revision == index;
        }
        else if (update.Action == RangeCatalogAction.UpdateBudget)
        {
            changed = update.Host is { } desiredHost && applied.Ranges?.Metadata.Budget is { } budget &&
                      NodeLimits.Find(budget, desiredHost.NodeId) is { } stored && index > update.ExpectedRevision && stored.UpdatedAt == index &&
                      stored == desiredHost with { EnrolledAt = stored.EnrolledAt, UpdatedAt = index };
        }
        else
        {
            var enrollment = NodeLimits.ConfirmedRevision(applied, update);
            changed = enrollment == index;
        }

        if (changed)
            return new CommandResult(CommandCode.Applied, applied.ClusterId, applied.Revision, index);

        var code = applied.Revision == index ? CommandCode.ChangeRefused : CommandCode.Unknown;
        return new CommandResult(code, applied.ClusterId, applied.Revision);
    }

    internal Task<CommandResult> SubmitRemovalAsync(CatalogRemovalRequest request, CancellationToken token) =>
        SubmitAsync(new RemoveNodeCommand(request, _catalog.Manifest), token);

    internal async Task<CommandResult> SubmitAsync(ICatalogEdit edit, CancellationToken token)
    {
        var cluster = _catalog.Manifest.ClusterId;
        if (edit.ClusterId != cluster)
            return new CommandResult(CommandCode.ClusterIdMismatch, cluster);
        if (_catalog.Current?.Ranges is not { Revision: > 0 })
            return new CommandResult(CommandCode.CatalogNotReady, cluster);

        var dispatched = false;
        try
        {
            using var lease = edit is RebalanceCommand ? await _evaluations.Gate.LockAsync(token).ConfigureAwait(false) : default;
            if (await ConfirmCatalogAsync(token).ConfigureAwait(false) is not { } read)
                return new CommandResult(CommandCode.NotCatalogLeader, cluster);

            if (edit.Prepare(read.State, out var command) is { } result)
                return result;

            if (edit is RebalanceCommand evaluation)
                return await _evaluations.ClaimAsync(this, evaluation, read.Leader, command!, token).ConfigureAwait(false);

            if (edit is TransferLeadershipCommand transfer)
                return await _transfers.TransferAsync(this, transfer, read.State, read.Leader, token).ConfigureAwait(false);

            dispatched = true;
            var (applied, index) = await read.Leader.CommitStampedCatalogAsync(command!, null, token).ConfigureAwait(false);
            return command switch
            {
                { Operation: CatalogOperation.BeginRemoval } when edit is RemoveNodeCommand removal => removal.Evaluate(applied),
                { Range: { Action: RangeCatalogAction.Policy or RangeCatalogAction.EnrollHost or RangeCatalogAction.UpdateBudget } update } => EvaluatePlacement(applied, update, index),
                _ => GroupCommands.Evaluate(applied, command!),
            };
        }
        catch (Exception error) when (ClusterCommandSubmission.Failure(error, dispatched) is { } code)
        {
            token.ThrowIfCancellationRequested();
            return new CommandResult(code, cluster);
        }
    }
}
