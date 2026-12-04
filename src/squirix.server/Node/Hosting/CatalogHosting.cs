using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Node.Hosting;

/// <summary>Configures the existing peer stack for explicit metadata genesis.</summary>
internal static class CatalogHosting
{
    internal static TopologyOptions ConfigureTopology(TopologyOptions cluster, GenesisManifest? manifest)
    {
        if (manifest == null)
            return cluster;

        _ = manifest.RequireVoter(cluster.NodeId);
        if (cluster is not { ReplicaCount: 3, ReplicationEnabled: true, AutomaticFailoverEnabled: true, QuorumReadsEnabled: true })
            throw new InvalidOperationException("Dynamic metadata voters require durable RF3 replication, automatic failover and quorum reads.");

        var peers = new ServerPeer[manifest.Voters.Length];
        for (var i = 0; i < peers.Length; i++)
        {
            var voter = manifest.Voters[i];
            peers[i] = new ServerPeer { NodeId = voter.NodeId, Uri = voter.NativeAddress, InterNodeUri = voter.PeerAddress };
        }

        return new TopologyOptions(peers)
        {
            ClusterId = manifest.ClusterId.ToString("D"),
            NodeId = cluster.NodeId,
            Uri = cluster.Uri,
            ForwardConnectTimeout = cluster.ForwardConnectTimeout,
            ReplicaCount = cluster.ReplicaCount,
            ReplicationEnabled = true,
            AutomaticFailoverEnabled = true,
            QuorumReadsEnabled = true,
        };
    }

    internal static void RegisterRoutes(NodeServices services, GenesisManifest manifest)
    {
        _ = services.ReplaceFactory<IReplicaGroupLocator>(_ => new CatalogBootstrapLocator(manifest));
        _ = services.ReplaceFactory<INodeLocator>(static sp => new CatalogOwnerLocator(sp.Require<CatalogHostState>()));
        _ = services.Use(new ReadinessCheck("catalog_map", static sp => new ReadyMap(sp.Require<CatalogHostState>())));
    }

    internal static void RegisterBootstrap(NodeServices services, string directory, GenesisManifest manifest, string localNodeId)
    {
        _ = services.Use(new CatalogHostState(directory, manifest, localNodeId));
        _ = services.RunService(static sp => new CatalogBootstrapService(
            sp.Require<CatalogHostState>(), sp.Require<ReplicaGroupCommitters>(), sp.Require<TimeProvider>()));
    }

    private sealed class ReadyMap : IReadinessCheck
    {
        private readonly CatalogHostState _catalog;

        internal ReadyMap(CatalogHostState catalog)
        {
            _catalog = catalog;
        }

        public Task<ReadinessResult> CheckHealthAsync(CancellationToken cancellationToken) =>
            Task.FromResult(_catalog.State?.Current?.Slots == null
                ? ReadinessResult.Unhealthy("The metadata group has not committed a serving slot map.")
                : ReadinessResult.Healthy("The metadata group has published the serving slot map."));
    }
}
