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
    private readonly Func<CatalogGroupDirectory?> _groups;

    internal CatalogReplicaLocator(GenesisManifest manifest, Func<CatalogGroupDirectory?> groups)
    {
        _groups = groups;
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

    public bool IsMember(string groupId, string nodeId) => Find(groupId).Contains(nodeId) ||
        (Guid.TryParseExact(groupId, "N", out var id) && string.Equals(_groups()?.FindPlacement(id)?.Learner?.Plan.CandidateNodeId, nodeId, StringComparison.Ordinal));

    internal string? PreferredCandidate(string groupId) =>
        Guid.TryParseExact(groupId, "N", out var id) ? _groups()?.FindPlan(id)?.PreferredLeader : null;

    private ReadOnlySpan<string> Find(string groupId)
    {
        if (string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
            return _members;

        ImmutableArray<string> voters = Guid.TryParseExact(groupId, "N", out var id)
            ? _groups()?.FindPlan(id)?.Voters ?? []
            : [];
        return voters.AsSpan();
    }
}
