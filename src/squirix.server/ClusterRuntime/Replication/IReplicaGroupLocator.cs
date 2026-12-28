using System;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Resolves the static ordered replica group for an original owner node.</summary>
internal interface IReplicaGroupLocator
{
    /// <summary>Gets the configured replica factor including the original owner.</summary>
    int ReplicaCount { get; }

    /// <summary>Writes the ordered replica group for <paramref name="originalOwnerNodeId" /> into <paramref name="destination" />.</summary>
    /// <param name="originalOwnerNodeId">Original owner selected by the slot map.</param>
    /// <param name="destination">Caller-owned destination whose length must equal <see cref="ReplicaCount" />.</param>
    void GetReplicaGroup(string originalOwnerNodeId, Span<string> destination);

    /// <summary>Captures the ordered member table for one group at the current placement.</summary>
    /// <param name="groupId">The group whose member table to capture.</param>
    /// <returns>The members in replica slot order.</returns>
    string[] GetReplicaMembers(string groupId)
    {
        var members = new string[ReplicaCount];
        GetReplicaGroup(groupId, members);
        return members;
    }
}
