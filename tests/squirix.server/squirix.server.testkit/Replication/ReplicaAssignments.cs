using System;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;

namespace Squirix.Server.TestKit.Replication;

/// <summary>Explicit membership for isolated transport fixtures.</summary>
[Immutable]
internal sealed class ReplicaAssignments
{
    private readonly string[] _nodes;

    /// <summary>Initializes a new instance of the <see cref="ReplicaAssignments" /> class.</summary>
    /// <param name="nodeIds">Configured peer node identifiers.</param>
    /// <exception cref="ArgumentException">Thrown when no distinct node identifiers are provided.</exception>
    internal ReplicaAssignments(ReadOnlySpan<string> nodeIds)
    {
        _nodes = CollectSortedDistinct(nodeIds);
        if (_nodes.Length == 0)
            throw new ArgumentException("At least one node must be provided.", nameof(nodeIds));
    }

    /// <summary>Gets the number of distinct physical nodes in this assignment.</summary>
    internal int Count => _nodes.Length;

    /// <summary>
    /// Writes the ordered replica group for <paramref name="originalOwnerNodeId" /> into <paramref name="destination" />.
    /// Destination length must equal <paramref name="replicaCount" />. Index 0 is the original owner.
    /// </summary>
    /// <param name="originalOwnerNodeId">Original owner selected by the slot partition.</param>
    /// <param name="replicaCount">Replica factor including the original owner.</param>
    /// <param name="destination">Caller-owned destination of length <paramref name="replicaCount" />.</param>
    /// <exception cref="ArgumentException">Thrown when the owner is unknown or destination length is invalid.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="replicaCount" /> is out of range.</exception>
    internal void WriteReplicaGroup(string originalOwnerNodeId, int replicaCount, Span<string> destination)
    {
        var ownerIndex = ValidateAndResolveOwner(originalOwnerNodeId, replicaCount, destination);
        destination[0] = _nodes[ownerIndex];
        for (var i = 1; i < replicaCount; i++)
            destination[i] = _nodes[i <= ownerIndex ? i - 1 : i];
    }

    private static string[] CollectSortedDistinct(ReadOnlySpan<string> nodeIds)
    {
        var distinct = DistinctNodeIds.InInsertionOrder(nodeIds);
        if (distinct.Length > 1)
            Array.Sort(distinct, StringComparer.Ordinal);

        return distinct;
    }

    private int IndexOf(string nodeId) => Array.BinarySearch(_nodes, nodeId, StringComparer.Ordinal);

    private int ValidateAndResolveOwner(string nodeId, int replicaCount, Span<string> destination)
    {
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        ValidateReplicaCount(replicaCount);
        if (destination.Length != replicaCount)
            throw new ArgumentException("Destination length must equal replicaCount.", nameof(destination));

        var owner = IndexOf(nodeId);
        return owner < 0 ? throw new ArgumentException("Original owner is not present in the assignment.", nameof(nodeId)) : owner;
    }

    private void ValidateReplicaCount(int count)
    {
        if (count < 1 || count > PolicyOptions.MaxReplicaCount || count > _nodes.Length)
            throw new ArgumentOutOfRangeException(nameof(count), count, "Replica count is out of range for the distinct member count.");
    }
}
