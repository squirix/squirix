using System;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;

namespace Squirix.Server.Networking.Peer;

internal static class ReplicationDispatch
{
    internal static async Task<BinaryResponse> DispatchAsync(PeerOperation operation, ReadOnlyMemory<byte> body, PeerCallContext context, SquirixReplicationServiceAdapter service)
    {
        WireMessage? response = operation switch
        {
            PeerOperation.AppendReplicaEntries => await service.AppendReplicaEntriesAsync(AppendReplicaEntriesRequest.Parser.ParseFrom(body.Span), context).ConfigureAwait(false),
            PeerOperation.ReplicaHeartbeat => service.Heartbeat(ReplicaHeartbeatRequest.Parser.ParseFrom(body.Span), context),
            PeerOperation.GetReplicaStatus => await service.GetReplicaStatusAsync(GetReplicaStatusRequest.Parser.ParseFrom(body.Span), context).ConfigureAwait(false),
            PeerOperation.OfferReplicaBootstrap => await service.OfferReplicaBootstrapAsync(OfferReplicaBootstrapRequest.Parser.ParseFrom(body.Span), context)
                                                                .ConfigureAwait(false),
            PeerOperation.TransferLeadership => await service.TransferLeadershipAsync(LeadershipTransferRequest.Parser.ParseFrom(body.Span), context).ConfigureAwait(false),
            PeerOperation.TransferPreVote => await service.PreVoteAsync(ReplicaVoteRequest.Parser.ParseFrom(body.Span), context, true).ConfigureAwait(false),
            PeerOperation.PreVote => await service.PreVoteAsync(ReplicaVoteRequest.Parser.ParseFrom(body.Span), context).ConfigureAwait(false),
            PeerOperation.RequestVote => await service.RequestVoteAsync(ReplicaVoteRequest.Parser.ParseFrom(body.Span), context).ConfigureAwait(false),
            PeerOperation.TransferReplicaState => await service.TransferReplicaStateAsync(TransferReplicaStateRequest.Parser.ParseBorrowed(body), context).ConfigureAwait(false),
            _ => null,
        };
        return response == null ? new BinaryResponse(FrameStatus.Unimplemented) : new BinaryResponse(FrameStatus.Ok, response);
    }
}
