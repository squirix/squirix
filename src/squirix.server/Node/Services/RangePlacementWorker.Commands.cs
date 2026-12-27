using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangePlacementWorker
{
    internal static (ClusterCommandResult Result, bool Matches) EvaluatePlacement(CatalogCheckpoint applied, RangeCatalogCommand update, ulong index)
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
            return (new ClusterCommandResult(ClusterCommandCode.Applied, applied.ClusterId, applied.Revision, index), true);

        var code = applied.Revision == index ? ClusterCommandCode.ChangeRefused : ClusterCommandCode.Unknown;
        return (new ClusterCommandResult(code, applied.ClusterId, applied.Revision), matches);
    }

    internal async Task<ClusterCommandResult> SubmitAsync(PlacementEdit edit, CancellationToken token)
    {
        var cluster = _catalog.Manifest.ClusterId;
        if (edit.ClusterId != cluster)
            return new ClusterCommandResult(ClusterCommandCode.ClusterIdMismatch, cluster);
        if (_catalog.Current?.Ranges is not { Revision: > 0 })
            return new ClusterCommandResult(ClusterCommandCode.CatalogNotReady, cluster);

        var dispatched = false;
        try
        {
            if (await ConfirmCatalogAsync(token).ConfigureAwait(false) is not { } read)
                return new ClusterCommandResult(ClusterCommandCode.NotCatalogLeader, cluster);

            var code = edit.Prepare(read.State, out var update);
            if (code != ClusterCommandCode.Applied)
                return new ClusterCommandResult(code, cluster, read.State.Revision);

            dispatched = true;
            var (result, _) = await CommitPlacementAsync(read.Leader, read.State, update!, token).ConfigureAwait(false);
            return result;
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            token.ThrowIfCancellationRequested();
            return new ClusterCommandResult(dispatched ? ClusterCommandCode.Unknown : ClusterCommandCode.QuorumUnavailable, cluster);
        }
    }

    private static async Task<(ClusterCommandResult Result, bool Matches)> CommitPlacementAsync(
        ReplicaGroupCommitter leader,
        CatalogCheckpoint state,
        RangeCatalogCommand update,
        CancellationToken token)
    {
        var command = new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: update);
        var (applied, index) = await leader.CommitStampedCatalogAsync(command, null, token).ConfigureAwait(false);
        return EvaluatePlacement(applied, update, index);
    }
}
