using System;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Resolves the metadata voters before a dynamic catalog has placed any data groups.</summary>
[Immutable]
internal sealed class CatalogBootstrapLocator : IReplicaGroupLocator
{
    private readonly string[] _members;

    internal CatalogBootstrapLocator(GenesisManifest manifest)
    {
        _members = new string[manifest.Voters.Length];
        for (var i = 0; i < _members.Length; i++)
            _members[i] = manifest.Voters[i].NodeId;
    }

    public int ReplicaCount => _members.Length;

    public void GetReplicaGroup(string originalOwnerNodeId, Span<string> destination)
    {
        if (!string.Equals(originalOwnerNodeId, CatalogLogCommand.GroupId, StringComparison.Ordinal) || destination.Length != _members.Length)
            throw new ArgumentException("Replica group is outside the bootstrap catalog.", nameof(originalOwnerNodeId));

        _members.AsSpan().CopyTo(destination);
    }
}
