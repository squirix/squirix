using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    private static readonly Func<IRangeHandoffHandler, string, RangeLeadershipFrame, CancellationToken, Task<RangeLeadershipFrame?>> LocalLeadership =
        static (local, node, frame, token) => local is IRangeLeadershipHandler handler
            ? handler.ExecuteLeadershipAsync(node, frame, token)
            : Task.FromResult<RangeLeadershipFrame?>(null);

    internal async Task<bool> CheckLeadershipAsync(CatalogCheckpoint state, RangePlacementIntent plan, CancellationToken token)
    {
        var request = new RangeLeadershipFrame
        {
            Cluster = state.ClusterId,
            Intent = plan.Group,
            Candidate = plan.Manual!.TargetIncarnation,
            Probe = Guid.NewGuid(),
            Revision = state.Revision,
            Configuration = plan.Manual.Configuration,
        };
        var reply = await ContactControlAsync(plan.SourceNode, PeerOperation.RangeLeadership, request, RangeLeadershipFrame.Parser, LocalLeadership, token).ConfigureAwait(false);
        return reply != null && request.Matches(reply) && reply.ObservedTerm == plan.LeaderTerm;
    }

    internal async Task<RangeLeadershipDriver.Observation?> ProbeLeadershipAsync(
        CatalogCheckpoint state,
        RangePlacementIntent intent,
        bool requestElection,
        CancellationToken token)
    {
        if (state.Groups?.FindPlacement(intent.Group) is not { } placement)
            return null;
        var request = new RangeLeadershipFrame
        {
            Cluster = state.ClusterId,
            Intent = intent.Id,
            Probe = Guid.NewGuid(),
            Revision = state.Revision,
            Configuration = RangeDecisionLedger.Configuration(state, intent.Group),
            RequestElection = requestElection,
        };
        if (request.Configuration == 0 || request.Find(state) != intent)
            return null;

        foreach (var voter in placement.EffectiveVoters)
        {
            token.ThrowIfCancellationRequested();
            var reply = await ContactControlAsync(voter, PeerOperation.RangeLeadership, request, RangeLeadershipFrame.Parser, LocalLeadership, token).ConfigureAwait(false);
            if (reply != null && request.Matches(reply))
                return new RangeLeadershipDriver.Observation(voter, reply.ObservedTerm, reply.Configuration);
        }

        return null;
    }
}
