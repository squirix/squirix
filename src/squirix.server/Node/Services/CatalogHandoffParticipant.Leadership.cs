using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffParticipant : IRangeLeadershipHandler
{
    public async Task<RangeLeadershipFrame?> ExecuteLeadershipAsync(string peer, RangeLeadershipFrame request, CancellationToken token)
    {
        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Leadership probes require a metadata voter.");
        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || request.Find(_catalog.Current) is not { } intent ||
            _committers.FindAuthorized(intent.Group.ToString("N")) is not { } leader ||
            leader.RunningPipeline is not { } pipeline || leader.Election is not { } election)
            return null;

        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        using var guard = await leader.Gate.LockAsync(token).ConfigureAwait(false);
        if (!ReferenceEquals(pipeline, leader.RunningPipeline) || leader.IsRetiring ||
            pipeline.VotingConfiguration is not { IsJoint: false } voting || voting.Index != request.Configuration ||
            election.ReadRoute() is not { HasAuthority: true } view || view.Term != pipeline.Term ||
            view.HighestObservedTerm > view.Term || view.Term < intent.LeaderTerm ||
            !_catalog.IsMetadataVoter(peer) || request.Find(_catalog.Current) != intent)
            return null;

        if (request.RequestElection && view.Term == intent.LeaderTerm && string.Equals(intent.SourceNode, _catalog.LocalNodeId, System.StringComparison.Ordinal))
        {
            token.ThrowIfCancellationRequested();
            _ = RangeVoluntaryTransfer.TryRequest(
                election,
                new RangeVoluntaryTransfer(
                    leader.GroupId,
                    intent.SourceNode,
                    intent.Target,
                    view.Term,
                    voting.Index,
                    intent.Id,
                    (group, source, target, term, id) => RangeLeadershipDriver.Authorize(_catalog.Current, group, source, target, term, id)));
        }

        return request.Reply(view.Term);
    }
}
