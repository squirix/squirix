using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;

namespace Squirix.Server.Node.Hosting;

/// <summary>Configures the existing peer stack for explicit metadata genesis.</summary>
internal static class CatalogHosting
{
    internal static TopologyOptions ConfigureTopology(TopologyOptions cluster, GenesisManifest? manifest)
    {
        if (manifest == null)
            return cluster;

        _ = manifest.RequireVoter(cluster.NodeId);
        if (!string.Equals(cluster.ClusterId, "cluster", StringComparison.Ordinal) &&
            (!Guid.TryParse(cluster.ClusterId, out var configured) || configured != manifest.ClusterId))
            throw new InvalidOperationException("Configured ClusterId must match the dynamic genesis manifest.");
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

    internal static async Task<GenesisManifest?> ReadStartupManifestAsync(
        SquirixServerOptions options, PersistenceOptions? persistence, CancellationToken cancellationToken)
    {
        if (!options.DynamicClusterEnabled)
            return null;

        if (options.GenesisManifestPath is { } file)
        {
            var directory = options.SettingsFilePath is { } settings ? Path.GetDirectoryName(settings)! : Directory.GetCurrentDirectory();
            return await CatalogGenesisStore.ReadExplicitManifestAsync(Path.GetFullPath(file, directory), cancellationToken).ConfigureAwait(false);
        }

        if (persistence == null)
            throw new InvalidOperationException("Dynamic metadata startup requires persistence.");

        var previous = await new CatalogGenesisStore(persistence.DataDir).ReadAsync(cancellationToken).ConfigureAwait(false);
        return previous is { } identity
            ? identity.Manifest
            : throw new InvalidDataException("A fresh metadata voter requires an explicit GenesisManifestPath.");
    }

    internal static void RegisterRoutes(NodeServices services, GenesisManifest manifest)
    {
        _ = services.Own(sp => new CatalogReplicaLocator(manifest, () => sp.Require<CatalogHostState>().State?.Current?.Groups));
        _ = services.ReplaceFactory<IReplicaGroupLocator>(static sp => sp.Require<CatalogReplicaLocator>());
        _ = services.ReplaceFactory<INodeLocator>(static sp => new CatalogOwnerLocator(sp.Require<CatalogHostState>()));
        _ = services.Use(new ReadinessCheck("catalog_map", static sp => new ReadyMap(sp.Require<CatalogHostState>())));
    }

    internal static void RegisterBootstrap(NodeServices services, string directory, GenesisManifest manifest, string localNodeId)
    {
        _ = services.Use(new CatalogHostState(directory, manifest, localNodeId));
        _ = services.Own(static sp => new CatalogJoinService(
            sp.Require<CatalogHostState>(), sp.Require<ReplicaGroupCommitters>(), sp.Require<VerifiedPeerCertificates>(), sp.Require<TimeProvider>()));
        _ = services.RunService(static sp => new CatalogBootstrapService(
            sp.Require<CatalogHostState>(),
            sp.Require<ReplicaGroupRegistry>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<ServerClientPool>(),
            sp.Require<TimeProvider>()));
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
