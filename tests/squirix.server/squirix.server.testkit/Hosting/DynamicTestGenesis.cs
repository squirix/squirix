using System;
using System.Collections.Immutable;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Builds one explicit metadata manifest for a hosted dynamic cluster.</summary>
internal static class DynamicTestGenesis
{
    internal static GenesisManifest Create(ServerPeer[] peers, Uri[] respAddresses)
    {
        if (peers.Length < GenesisManifest.MetadataVoters || respAddresses.Length != peers.Length)
            throw new ArgumentException("The dynamic fixture requires three metadata voters and one RESP address per node.", nameof(respAddresses));

        var voters = ImmutableArray.CreateBuilder<CatalogNodeIdentity>(GenesisManifest.MetadataVoters);
        var dataMembers = ImmutableArray.CreateBuilder<CatalogNodeIdentity>(peers.Length - voters.Capacity);
        for (var i = 0; i < peers.Length; i++)
        {
            var peer = peers[i];
            var member = new CatalogNodeIdentity(peer.NodeId, Guid.NewGuid(), peer.InterNodeUri!, peer.Uri, respAddresses[i]);
            (i < voters.Capacity ? voters : dataMembers).Add(member);
        }

        return new GenesisManifest(1, Guid.NewGuid(), voters.MoveToImmutable())
        {
            DataMembers = dataMembers.Count == 0 ? default : dataMembers.MoveToImmutable(),
        };
    }
}
