using System;
using System.Collections.Immutable;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Resolves metadata voters and catalog-authorized data replicas.</summary>
[Immutable]
internal sealed class CatalogReplicaLocator : IReplicaGroupLocator, IReplicaMembership
{
    private readonly string[] _members;
    private readonly Func<CatalogCheckpoint?> _current;

    internal CatalogReplicaLocator(GenesisManifest manifest, Func<CatalogCheckpoint?> current)
    {
        _current = current;
        _members = new string[manifest.Voters.Length];
        for (var i = 0; i < _members.Length; i++)
            _members[i] = manifest.Voters[i].NodeId;
    }

    public int ReplicaCount => _members.Length;

    public void GetReplicaGroup(string originalOwnerNodeId, Span<string> destination)
    {
        var members = Find(originalOwnerNodeId);
        if (members.IsEmpty || members.Length != destination.Length)
            throw new ArgumentException("Replica group does not have a matching catalog membership.", nameof(originalOwnerNodeId));

        members.CopyTo(destination);
    }

    public string[] GetReplicaMembers(string groupId) => [.. Find(groupId)];

    public bool IsMember(string groupId, string nodeId) =>
        string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal)
            ? IsMetadataMember(nodeId)
            : FindPlacement(groupId)?.IsAssigned(nodeId) == true;

    internal ImmutableArray<string> GetInitialMetadataVoters() => [.. _members];

    internal string? PreferredCandidate(string groupId) => FindPlacement(groupId)?.PreferredVoter;

    private bool IsMetadataMember(string nodeId)
    {
        var current = _current();
        return (current?.MetadataVoting?.CanVote(nodeId) ?? _members.AsSpan().Contains(nodeId)) ||
            (current != null && string.Equals(CatalogMetadataLearners.Pending(current.MetadataLearners)?.Plan.CandidateNodeId, nodeId, StringComparison.Ordinal));
    }

    private CatalogGroupPlacement? FindPlacement(string groupId)
    {
        var state = _current();
        return state != null && Guid.TryParseExact(groupId, "N", out var id) && !RangeGroupLifecycle.IsRetired(state, id)
            ? state.Groups?.FindPlacement(id)
            : null;
    }

    private ReadOnlySpan<string> Find(string groupId)
    {
        if (string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            return _current()?.MetadataVoting is { } voting ? voting.Voters.AsSpan() : _members;

        ImmutableArray<string> voters = FindPlacement(groupId)?.EffectiveVoters ?? [];
        return voters.AsSpan();
    }
}
