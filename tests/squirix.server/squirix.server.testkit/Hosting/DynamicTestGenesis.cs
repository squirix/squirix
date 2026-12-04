using System;
using System.Collections.Immutable;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Builds one explicit manifest for all hosts in a dynamic benchmark cluster.</summary>
internal static class DynamicTestGenesis
{
    internal static GenesisManifest Create(ServerPeer[] peers, Uri[] respAddresses)
    {
        if (peers.Length != GenesisManifest.MetadataVoters || respAddresses.Length != peers.Length)
            throw new ArgumentException("The dynamic benchmark requires one RESP address per metadata voter.", nameof(respAddresses));

        var voters = ImmutableArray.CreateBuilder<CatalogNodeIdentity>(peers.Length);
        for (var i = 0; i < peers.Length; i++)
        {
            var peer = peers[i];
            voters.Add(new CatalogNodeIdentity(peer.NodeId, Guid.NewGuid(), peer.InterNodeUri!, peer.Uri, respAddresses[i]));
        }

        return new GenesisManifest(1, Guid.NewGuid(), voters.MoveToImmutable());
    }
}
