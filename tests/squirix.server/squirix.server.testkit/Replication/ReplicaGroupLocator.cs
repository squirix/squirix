using System;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;

namespace Squirix.Server.TestKit.Replication;

/// <summary>Default <see cref="IReplicaGroupLocator" /> backed by a <see cref="ReplicaAssignments" />.</summary>
[Immutable]
internal sealed class ReplicaGroupLocator : IReplicaGroupLocator
{
    private readonly ReplicaAssignments _assignment;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupLocator" /> class.</summary>
    /// <param name="assignment">Physical node assignment.</param>
    /// <param name="replicaCount">Replica factor including the original owner.</param>
    internal ReplicaGroupLocator(ReplicaAssignments assignment, int replicaCount)
    {
        ArgumentNullException.ThrowIfNull(assignment);
        if (replicaCount < 1 || replicaCount > PolicyOptions.MaxReplicaCount || replicaCount > assignment.Count)
            throw new ArgumentOutOfRangeException(nameof(replicaCount), replicaCount, "Replica count is out of range for the physical assignment.");

        _assignment = assignment;
        ReplicaCount = replicaCount;
    }

    /// <inheritdoc />
    public int ReplicaCount { get; }

    /// <inheritdoc />
    public void GetReplicaGroup(string originalOwnerNodeId, Span<string> destination) => _assignment.WriteReplicaGroup(originalOwnerNodeId, ReplicaCount, destination);
}
