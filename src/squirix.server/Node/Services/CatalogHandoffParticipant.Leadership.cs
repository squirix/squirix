using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffParticipant : IRangeLeadershipHandler
{
    public async Task<RangeLeadershipFrame?> ExecuteLeadershipAsync(string peer, RangeLeadershipFrame request, CancellationToken token)
    {
        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Leadership probes require a metadata voter.");
        if (request.Candidate != Guid.Empty)
            return await CheckCandidateAsync(peer, request, token).ConfigureAwait(false);
        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || request.Find(_catalog.Current) is not { } intent ||
            _committers.FindAuthorized(intent.Group.ToString("N")) is not { } leader || leader.RunningPipeline is not { } pipeline || leader.Election is not { } election)
            return null;

        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        using var guard = await leader.Gate.LockAsync(token).ConfigureAwait(false);
        if (!ReferenceEquals(pipeline, leader.RunningPipeline) || leader.IsRetiring || pipeline.VotingConfiguration is not { IsJoint: false } voting ||
            voting.Index != request.Configuration || election.ReadRoute() is not { HasAuthority: true } view || view.Term != pipeline.Term ||
            view.HighestObservedTerm > view.Term || view.Term < intent.LeaderTerm || !_catalog.IsMetadataVoter(peer) || request.Find(_catalog.Current) != intent)
            return null;

        if (request.RequestElection && view.Term == intent.LeaderTerm && string.Equals(intent.SourceNode, _catalog.LocalNodeId, StringComparison.Ordinal))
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

    private async Task<RangeLeadershipFrame?> CheckCandidateAsync(string peer, RangeLeadershipFrame request, CancellationToken token)
    {
        if (!_catalog.Manifest.EnableLeadershipTransfers || request.RequestElection || request.ObservedTerm != 0 ||
            _committers.FindAuthorized(request.Intent.ToString("N")) is not { } leader || leader.RunningPipeline is not { } pipeline ||
            leader.Election is not { } election || !leader.Registry.TryGetLog(leader.GroupId, out var log))
            return null;

        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        using var guard = await leader.Gate.LockAsync(token).ConfigureAwait(false);
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        if (!ReferenceEquals(pipeline, leader.RunningPipeline) || leader.IsRetiring || pipeline.VotingConfiguration is not { IsJoint: false } voting ||
            voting.Index != request.Configuration || !ReplicaVotingRecord.Matches(voting, status.VotingConfiguration) ||
            !election.HasAuthority || election.HighestObservedTerm != pipeline.Term || status.CurrentTerm != pipeline.Term || status.CommitIndex < voting.Index ||
            !_catalog.IsMetadataVoter(peer) || _catalog.Current is not { } state || state.ClusterId != request.Cluster || state.Revision != request.Revision ||
            RangeDecisionLedger.Configuration(state, request.Intent) != voting.Index)
            return null;

        var recent = election.Options.ElectionTimeout;
        var source = voting.Members.IndexOf(_catalog.LocalNodeId);
        if (source < 0 || !election.HasQuorumContact(source, recent))
            return null;
        foreach (var member in voting.Members)
        {
            if (state.Membership!.FindNode(member)?.Incarnation != request.Candidate)
                continue;
            var slot = voting.Members.IndexOf(member);
            return slot != source && election.ElectableContacts.CanStand(slot, recent) && leader.ReadCoordinator()?.MatchIndexFor(slot) >= status.LastLogIndex
                ? request.Reply(pipeline.Term)
                : null;
        }

        return null;
    }
}
