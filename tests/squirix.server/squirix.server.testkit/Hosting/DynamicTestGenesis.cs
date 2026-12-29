using System;
using System.Collections.Immutable;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;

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
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>(peers.Length);
        for (var i = 0; i < peers.Length; i++)
        {
            var peer = peers[i];
            var member = new CatalogNodeIdentity(peer.NodeId, Guid.NewGuid(), peer.InterNodeUri!, peer.Uri, respAddresses[i]);
            (i < voters.Capacity ? voters : dataMembers).Add(member);
            hosts.Add(
                new RangePlacementBudgetHost(
                    member.NodeId,
                    member.Incarnation,
                    member.NodeId,
                    member.NodeId,
                    true,
                    64,
                    32,
                    new RangePlacementResources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                    default,
                    new RangePlacementResources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000)));
        }

        return new GenesisManifest(GenesisManifest.RangeVersion, Guid.NewGuid(), voters.MoveToImmutable())
        {
            DataMembers = dataMembers.Count == 0 ? default : dataMembers.MoveToImmutable(),
            InitialGroups = peers.Length,
            PlacementBudget = new RangePlacementBudget(1, peers.Length, 256, peers.Length, (peers.Length / 2) + 1, hosts.MoveToImmutable()),
        };
    }
}
