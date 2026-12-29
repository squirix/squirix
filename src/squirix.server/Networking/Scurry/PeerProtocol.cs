using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;

namespace Squirix.Server.Networking.Scurry;

/// <summary>Maps native peer operations to their routes and diagnostic paths.</summary>
internal static class PeerProtocol
{
    internal const string Prefix = "/squirix/peer/v1/";

    private const string OwnerPrefix = Prefix + "owner/";
    private const string ReplicationPrefix = Prefix + "replication/";

    internal static (string? Path, BinaryOperation? OwnerOperation) Route(PeerOperation operation) => operation switch
    {
        PeerOperation.SetEntry => (OwnerPrefix + nameof(PeerOperation.SetEntry), BinaryOperation.SetEntry),
        PeerOperation.GetEntry => (OwnerPrefix + nameof(PeerOperation.GetEntry), BinaryOperation.GetEntry),
        PeerOperation.GetValue => (OwnerPrefix + nameof(PeerOperation.GetValue), BinaryOperation.GetValue),
        PeerOperation.Remove => (OwnerPrefix + nameof(PeerOperation.Remove), BinaryOperation.Remove),
        PeerOperation.TryAddEntry => (OwnerPrefix + nameof(PeerOperation.TryAddEntry), BinaryOperation.TryAddEntry),
        PeerOperation.Touch => (OwnerPrefix + nameof(PeerOperation.Touch), BinaryOperation.Touch),
        PeerOperation.RemoveExpiration => (OwnerPrefix + nameof(PeerOperation.RemoveExpiration), BinaryOperation.RemoveExpiration),
        PeerOperation.Update => (OwnerPrefix + nameof(PeerOperation.Update), BinaryOperation.Update),
        PeerOperation.GetExpiration => (OwnerPrefix + nameof(PeerOperation.GetExpiration), BinaryOperation.GetExpiration),
        PeerOperation.GetOrAdd => (OwnerPrefix + nameof(PeerOperation.GetOrAdd), BinaryOperation.GetOrAdd),
        PeerOperation.SetDistributed => (OwnerPrefix + nameof(PeerOperation.SetDistributed), BinaryOperation.SetDistributed),
        PeerOperation.GetDistributed => (OwnerPrefix + nameof(PeerOperation.GetDistributed), BinaryOperation.GetDistributed),
        PeerOperation.RefreshDistributed => (OwnerPrefix + nameof(PeerOperation.RefreshDistributed), BinaryOperation.RefreshDistributed),
        PeerOperation.ReplaceEntryIfPresent => (OwnerPrefix + nameof(PeerOperation.ReplaceEntryIfPresent), BinaryOperation.Update),
        PeerOperation.GetRespValue => (OwnerPrefix + nameof(PeerOperation.GetRespValue), BinaryOperation.GetValue),
        PeerOperation.AppendReplicaEntries => (ReplicationPrefix + nameof(PeerOperation.AppendReplicaEntries), null),
        PeerOperation.ReplicaHeartbeat => (ReplicationPrefix + nameof(PeerOperation.ReplicaHeartbeat), null),
        PeerOperation.GetReplicaStatus => (ReplicationPrefix + nameof(PeerOperation.GetReplicaStatus), null),
        PeerOperation.OfferReplicaBootstrap => (ReplicationPrefix + nameof(PeerOperation.OfferReplicaBootstrap), null),
        PeerOperation.TransferLeadership => (ReplicationPrefix + nameof(PeerOperation.TransferLeadership), null),
        PeerOperation.TransferPreVote => (ReplicationPrefix + nameof(PeerOperation.TransferPreVote), null),
        PeerOperation.PreVote => (ReplicationPrefix + nameof(PeerOperation.PreVote), null),
        PeerOperation.RequestVote => (ReplicationPrefix + nameof(PeerOperation.RequestVote), null),
        PeerOperation.RangeHandoff => (ReplicationPrefix + nameof(PeerOperation.RangeHandoff), null),
        PeerOperation.RangeGrant => (ReplicationPrefix + nameof(PeerOperation.RangeGrant), null),
        PeerOperation.RangeLeadership => (ReplicationPrefix + nameof(PeerOperation.RangeLeadership), null),
        PeerOperation.RangeObservation => (ReplicationPrefix + nameof(PeerOperation.RangeObservation), null),
        PeerOperation.RangeGeometry => (ReplicationPrefix + nameof(PeerOperation.RangeGeometry), null),
        PeerOperation.RangeRetirement => (ReplicationPrefix + nameof(PeerOperation.RangeRetirement), null),
        PeerOperation.RespForward => (OwnerPrefix + nameof(PeerOperation.RespForward), null),
        PeerOperation.TransferReplicaState => (ReplicationPrefix + nameof(PeerOperation.TransferReplicaState), null),
        _ => default,
    };
}
