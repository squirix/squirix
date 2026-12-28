using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangePlacementWorker
{
    internal static (CommandResult Result, bool Matches) EvaluatePlacement(CatalogCheckpoint applied, RangeCatalogCommand update, ulong index)
    {
        // Legacy boolean edits report a matching value. Only the stamped entry can prove which writer changed it.
        bool matches;
        bool changed;
        if (update.Policy is { } desired)
        {
            var policy = applied.Ranges!.Metadata.Policy;
            matches = policy.Revision > update.ExpectedRevision && policy == desired with { Revision = policy.Revision };
            changed = matches && policy.Revision == index;
        }
        else
        {
            var enrollment = PlacementHost.ConfirmedRevision(applied, update);
            matches = enrollment != null;
            changed = enrollment == index;
        }

        if (changed)
            return (new CommandResult(CommandCode.Applied, applied.ClusterId, applied.Revision, index), true);

        var code = applied.Revision == index ? CommandCode.ChangeRefused : CommandCode.Unknown;
        return (new CommandResult(code, applied.ClusterId, applied.Revision), matches);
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
                { Range: { Action: RangeCatalogAction.Policy or RangeCatalogAction.EnrollHost } update } => EvaluatePlacement(applied, update, index).Result,
                _ => GroupCommands.Evaluate(applied, command!),
            };
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            token.ThrowIfCancellationRequested();
            return new CommandResult(dispatched ? CommandCode.Unknown : CommandCode.QuorumUnavailable, cluster);
        }
    }

    private static async Task<(CommandResult Result, bool Matches)> CommitPlacementAsync(
        ReplicaGroupCommitter leader,
        CatalogCheckpoint state,
        RangeCatalogCommand update,
        CancellationToken token)
    {
        var command = GroupCommands.Range(state, update);
        var (applied, index) = await leader.CommitStampedCatalogAsync(command, null, token).ConfigureAwait(false);
        return EvaluatePlacement(applied, update, index);
    }
}
