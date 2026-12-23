using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Defines canonical replica log record names and maps operation scopes to idempotency record kinds.</summary>
internal static class GroupRecordKinds
{
    internal const string ControlScope = "squirix:control";

    /// <summary>The canonical name of an expiration record.</summary>
    internal const string Expiration = "expiration";

    /// <summary>The canonical name of a leader-term record.</summary>
    internal const string LeaderTerm = "leader-term";

    /// <summary>The canonical name of a user-mutation record.</summary>
    internal const string UserMutation = "user-mutation";

    internal static GroupRecordKind Of(PreparedReplicaMutation mutation) =>
        mutation.IsControlRecord ? GroupRecordKind.Control : FromScope(mutation.OperationScope);

    /// <summary>Returns the record kind of an operation scope.</summary>
    /// <param name="scope">The operation scope of the record.</param>
    /// <returns>
    /// <see cref="GroupRecordKind.Expiration" /> for the expiration scope, <see cref="GroupRecordKind.LeaderTerm" /> for the leader-term
    /// scope, and <see cref="GroupRecordKind.UserMutation" /> for any other scope, which is a cache name.
    /// </returns>
    internal static GroupRecordKind FromScope(string scope) => scope switch
    {
        ReplicaExpirationOperationId.OperationScope => GroupRecordKind.Expiration,
        ReplicaLeaderOperationId.OperationScope => GroupRecordKind.LeaderTerm,
        _ => GroupRecordKind.UserMutation,
    };
}
