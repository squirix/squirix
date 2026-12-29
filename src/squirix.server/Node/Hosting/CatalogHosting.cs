using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

/// <summary>Configures the existing peer stack for explicit metadata genesis.</summary>
internal static class CatalogHosting
{
    internal static TopologyOptions ConfigureTopology(TopologyOptions cluster, GenesisManifest? manifest, CatalogJoinReceipt? joined)
    {
        if (manifest == null)
            return cluster;

        if (joined == null)
            _ = manifest.RequireMember(cluster.NodeId);
        else if (!string.Equals(cluster.NodeId, joined.Admission.Node.NodeId, StringComparison.Ordinal))
            throw new InvalidDataException("The configured node differs from the durable join identity.");
        if (!string.Equals(cluster.ClusterId, "cluster", StringComparison.Ordinal) && (!Guid.TryParse(cluster.ClusterId, out var configured) || configured != manifest.ClusterId))
            throw new InvalidOperationException("Configured ClusterId must match the dynamic genesis manifest.");
        if (cluster is not { ReplicationEnabled: true, AutomaticFailoverEnabled: true, QuorumReadsEnabled: true } || cluster.ReplicaCount != manifest.DataReplicaCount)
        {
            throw new InvalidOperationException(
                "Dynamic genesis membership must match the configured data replica count, with durable replication, automatic failover and quorum reads.");
        }

        var members = manifest.Members;
        var peers = new ServerPeer[members.Length + (joined == null ? 0 : 1)];
        for (var i = 0; i < members.Length; i++)
            peers[i] = ToTopologyPeer(cluster, members[i]);
        if (joined != null)
            peers[^1] = ToTopologyPeer(cluster, joined.Admission.Node);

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
            RebalanceConcurrency = cluster.RebalanceConcurrency,
        };
    }

    internal static async Task<CatalogJoinReceipt> PrepareJoinAsync(TopologyOptions cluster, CompositionArgs args, CancellationToken token)
    {
        if (args.DynamicJoin is not { } join || args.PersistenceOptions is not { } persistence || !Guid.TryParse(cluster.ClusterId, out var clusterId) || clusterId == Guid.Empty)
            throw new InvalidOperationException("Joining requires a persistent volume, seed settings and the existing cluster UUID.");

        RequireRangeJoinPolicy(cluster);
        var data = RangeVolume.Preflight(persistence.DataDir, clusterId);
        var store = new CatalogJoinStore(data, true);
        await store.CheckFreshStartupAsync(token).ConfigureAwait(false);
        var seeds = ValidateSeeds(join.Seeds, cluster.NodeId);
        var mtls = args.MtlsOptions ?? MtlsOptionsResolver.ResolveFromEnvironment();
        ReplicationActivationGuard.ThrowIfDisallowed(cluster.ReplicaCount, true, mtls, cluster.ReplicationEnabled);
        using var loaded = args.Certificate == null ? MtlsCertificate.Load(mtls, cluster.Uri.Port, true, cluster.NodeId) : null;
        var client = new CatalogSeedClient(args.Certificate ?? loaded!, TimeProvider.System);
        using var volume = await RangeVolume.OpenAsync(persistence.DataDir, clusterId, token).ConfigureAwait(false);
        var configured = new CatalogNodeIdentity(cluster.NodeId, Guid.Empty, join.PeerAddress, join.NativeAddress, join.RespAddress);
        var request = await store.PrepareAsync(clusterId, configured, token, cluster.ReplicaCount).ConfigureAwait(false);
        var saved = await store.ReadReceiptAsync(token).ConfigureAwait(false);
        if (saved != null)
            return saved;

        var reply = await client.JoinForAdmissionAsync(seeds, request, token).ConfigureAwait(false);
        return reply.Status switch
        {
            CatalogJoinStatus.Unavailable => throw new IOException("No configured seed could reach the metadata leader for admission."),
            CatalogJoinStatus.Rejected => throw new InvalidDataException("The metadata catalog rejected the configured joining identity."),
            _ => await store.CompleteAsync(reply, token).ConfigureAwait(false),
        };
    }

    internal static async Task<(GenesisManifest? Genesis, CatalogJoinReceipt? Joined)> ReadStartupIdentityAsync(
        SquirixServerOptions options,
        PersistenceOptions? persistence,
        CancellationToken cancellationToken)
    {
        if (!options.UsesClusterCatalog || options.Join != null)
            return default;

        if (options.Genesis != null || options.GenesisManifestPath != null)
        {
            var manifest = await ReadGenesisAsync(options, cancellationToken).ConfigureAwait(false);
            if (manifest.Version != GenesisManifest.RangeVersion)
                throw new InvalidDataException("This manifest predates range placement. Configure a new data directory and a range genesis manifest.");
            GenesisManifest? durable = null;
            if (persistence != null)
            {
                var data = RangeVolume.Preflight(persistence.DataDir, manifest.ClusterId);
                durable = await new CatalogGenesisStore(data).CheckFreshStartupAsync(cancellationToken).ConfigureAwait(false);
            }

            manifest = manifest.ResolveBootstrap(durable);
            _ = RangeGroupAdmission.Initial(manifest);
            return (manifest, null);
        }

        if (persistence == null)
            throw new InvalidOperationException("Dynamic metadata startup requires persistence.");

        var cluster = RangeVolume.ReadCluster(persistence.DataDir) ?? ThrowHelper.Throw<Guid>(
            new InvalidDataException("No range cluster descriptor. A fresh dynamic node requires an explicit GenesisManifestPath or join settings."));
        var path = Path.Join(persistence.DataDir, RangeVolume.DataName);
        var previous = await new CatalogGenesisStore(path).ReadAsync(cancellationToken).ConfigureAwait(false);
        var joined = await new CatalogJoinStore(path, true).ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
        if (previous != null && joined != null)
            throw new InvalidDataException("A cluster volume cannot contain both voter and joined identities.");

        var identity = previous?.Manifest ?? joined?.Manifest ??
            ThrowHelper.Throw<GenesisManifest>(new InvalidDataException("A fresh dynamic node requires an explicit GenesisManifestPath or join settings."));
        return identity.Version != GenesisManifest.RangeVersion || identity.ClusterId != cluster
            ? throw new InvalidDataException("The cluster identity differs from its volume descriptor.")
            : (identity, joined);
    }

    internal static void RegisterBootstrap(
        NodeServices services,
        string directory,
        GenesisManifest manifest,
        string localNodeId,
        CatalogJoinReceipt? joined,
        CatalogLearnerPlan? proposedMetadataLearner)
    {
        _ = services.Use(new CatalogHostState(directory, manifest, localNodeId, joined, proposedMetadataLearner));
        _ = services.Own(static sp => new RangeHandoffEvents(sp.Require<IServerLoggerFactory>().CreateLogger(RangeHandoffEvents.Category)));
        _ = services.Own(static sp => new CatalogHandoffLoad(sp.Require<TimeProvider>()));
        _ = services.Own<IRangeHandoffHandler>(static sp => new CatalogHandoffParticipant(sp.Require<CatalogHostState>(), sp.Require<ReplicaGroupCommitters>()));
        _ = services.Own(static sp => new CatalogJoinService(
            sp.Require<CatalogHostState>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<VerifiedPeerCertificates>(),
            sp.Require<TimeProvider>()));
        _ = services.Own(static sp => new CatalogLearnerProofObserver(
            sp.Require<ReplicaGroupRegistry>(),
            sp.Require<IGroupLeaderTable>(),
            sp.Require<IReplicaBootstrapGateway>(),
            sp.Require<TopologyOptions>(),
            sp.Require<TimeProvider>()));
        _ = services.Own<IClusterDirectAuthority>(static sp =>
        {
            var catalog = sp.Require<CatalogHostState>();
            return new CatalogNativeRangeAuthority(() => catalog.Serving, sp.Require<IGroupLeaderTable>(), sp.Require<CatalogLearnerProofObserver>().ObserveLeaderAsync);
        });
        _ = services.Own<IRespRangeAuthority>(static sp => new CatalogRespRangeAuthority(
            sp.Require<CatalogHostState>(),
            sp.Require<IGroupLeaderTable>(),
            sp.Require<CatalogLearnerProofObserver>(),
            sp.Require<OwnerRouteMetrics>(),
            sp.Require<IServerClientPool>(),
            sp.Require<TimeProvider>(),
            sp.Require<IServerLoggerFactory>().CreateLogger<CatalogRespRangeAuthority>()));
        _ = services.Own<RespPeerDispatch>(static sp =>
        {
            var catalog = sp.Require<CatalogHostState>();
            var commands = sp.Require<CacheCommands>();
            var clock = sp.Require<TimeProvider>();
            return (peer, frame, token) =>
            {
                RespPeerTransport.RequireAdmission(catalog.Serving, catalog.LocalNodeId, peer, frame);
                return RespPeerTransport.ReceiveAsync(frame, clock, commands.ExecuteForwardedAsync, token);
            };
        });
        _ = services.Own<IAtomicSlotRemove>(static sp => new AtomicSlotRemove(
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<INodeLocator>(),
            sp.Require<IClusterDirectAuthority>()));
        _ = services.Own<IClusterKeyScan>(static sp => new CatalogKeyScan(
            sp.Require<CatalogHostState>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<ICacheOwner<StoredValue>>(),
            sp.Require<INodeLocator>(),
            sp.Require<OwnerCache>().Value));
        _ = services.Own<IClusterTopologyDiscovery>(static sp => new CatalogTopologyDiscovery(
            sp.Require<CatalogHostState>(),
            sp.Require<IGroupLeaderTable>(),
            sp.Require<CatalogLearnerProofObserver>(),
            sp.Require<TimeProvider>()));
        RegisterWorkers(services, manifest, localNodeId);
    }

    internal static void RegisterRoutes(NodeServices services, GenesisManifest manifest)
    {
        _ = services.Own(sp => new CatalogReplicaLocator(manifest, () => sp.Require<CatalogHostState>().Current));
        _ = services.Own<IReplicaGroupLocator>(static sp => sp.Require<CatalogReplicaLocator>());
        _ = services.Own<INodeLocator>(static sp => new CatalogOwnerLocator(sp.Require<CatalogHostState>()));
        _ = services.Use(RingFingerprint.FromCatalogDigest(CatalogGenesisStore.ComputeDigest(manifest)));
        _ = services.Use(new ReadinessCheck("catalog_map", static sp => new ReadyMap(sp.Require<CatalogHostState>())));
    }

    internal static void RequireRangeJoinPolicy(TopologyOptions cluster)
    {
        if (cluster is not { ReplicationEnabled: true, AutomaticFailoverEnabled: true, QuorumReadsEnabled: true, ReplicaCount: 3 or 4 or 5 })
            throw new InvalidOperationException("Joining requires RF3, RF4 or RF5 with replication, automatic failover and quorum reads.");
    }

    private static Task<GenesisManifest> ReadGenesisAsync(SquirixServerOptions options, CancellationToken cancellationToken)
    {
        if (options.Genesis is { } genesis)
            return Task.FromResult(Clustering.Genesis.Build(genesis));

        var directory = options.SettingsFilePath is { } settings ? Path.GetDirectoryName(settings)! : Directory.GetCurrentDirectory();
        return CatalogGenesisStore.ReadExplicitManifestAsync(Path.GetFullPath(options.GenesisManifestPath!, directory), cancellationToken);
    }

    private static void RegisterWorkers(NodeServices services, GenesisManifest manifest, string localNodeId)
    {
        _ = services.RunService(static sp => new CatalogBootstrapService(
            sp.Require<CatalogHostState>(),
            (sp.Require<ReplicaGroupRegistry>(), sp.Require<ReplicaGroupAppliers>()),
            sp.Require<ReplicaGroupCommitters>(),
            (sp.Require<ServerClientPool>().AddAdmittedPeer, sp.Require<ServerClientPool>().RetirePeerAsync),
            sp.Require<TimeProvider>(),
            new CatalogSeedClient(sp.Require<MtlsCertificate>(), sp.Require<TimeProvider>()),
            sp.Require<CatalogLearnerProofObserver>()));
        _ = services.RunService(sp =>
        {
            var catalog = sp.Require<CatalogHostState>();
            var committers = sp.Require<ReplicaGroupCommitters>();
            var clock = sp.Require<TimeProvider>();
            var peers = new CatalogHandoffPeerClient(localNodeId, sp.Require<IGroupLeaderTable>(), sp.Require<IServerClientPool>(), sp.Require<IRangeHandoffHandler>(), clock);
            return new CatalogHandoffWorker(
                catalog,
                committers,
                clock,
                sp.Require<RangeHandoffEvents>(),
                sp.Require<CatalogHandoffLoad>(),
                sp.Require<TopologyOptions>(),
                peers.RangePeers(catalog, committers, sp.Find<RangeObservationExchange>()?.Reservations));
        });

        if (manifest.Version == GenesisManifest.RangeVersion)
        {
            _ = services.Own(sp => new CatalogHandoffPeerClient(
                localNodeId,
                sp.Require<IGroupLeaderTable>(),
                sp.Require<IServerClientPool>(),
                sp.Require<IRangeHandoffHandler>(),
                sp.Require<TimeProvider>()));
            _ = services.RunService(static sp => new RangeRelocationWorker(
                sp.Require<ReplicaGroupCommitters>(),
                sp.Require<CatalogHandoffPeerClient>(),
                sp.Require<CatalogLearnerProofObserver>(),
                sp.Require<TimeProvider>()));
        }

        _ = services.RunService(static sp => new CatalogLearnerSyncService(
            sp.Require<CatalogHostState>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<ReplicaStateTransfers>(),
            sp.Require<TimeProvider>()));
    }

    private static ServerPeer ToTopologyPeer(TopologyOptions local, CatalogNodeIdentity peer) => new()
    {
        NodeId = peer.NodeId,
        Uri = string.Equals(local.NodeId, peer.NodeId, StringComparison.Ordinal) ? local.Uri : peer.NativeAddress,
        InterNodeUri = peer.PeerAddress,
    };

    private static (string NodeId, Uri Address)[] ValidateSeeds(IReadOnlyList<SquirixServerPeerOptions> seeds, string localNode)
    {
        ArgumentNullException.ThrowIfNull(seeds);
        var validated = new (string NodeId, Uri Address)[seeds.Count];
        var identities = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < seeds.Count; i++)
        {
            var seed = seeds[i];
            if (seed == null || string.IsNullOrWhiteSpace(seed.NodeId) || string.Equals(localNode, seed.NodeId, StringComparison.Ordinal) || !identities.Add(seed.NodeId) ||
                seed.Uri is not { IsAbsoluteUri: true, Port: > 0 } address || !string.Equals(address.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal) ||
                !string.Equals(address.AbsolutePath, "/", StringComparison.Ordinal) || address.UserInfo.Length != 0 || address.Query.Length != 0 || address.Fragment.Length != 0)
                throw new InvalidDataException("Catalog seeds require distinct remote node IDs and HTTPS peer origins.");

            validated[i] = (seed.NodeId, address);
        }

        return validated;
    }

    private sealed class ReadyMap : IReadinessCheck
    {
        private readonly CatalogHostState _catalog;

        internal ReadyMap(CatalogHostState catalog)
        {
            _catalog = catalog;
        }

        public Task<ReadinessResult> CheckHealthAsync(CancellationToken cancellationToken) => Task.FromResult(
            _catalog.Serving?.Ranges is { Revision: > 0, Routes.IsDefaultOrEmpty: false }
                ? ReadinessResult.Healthy("The metadata group has published the serving range map.")
                : ReadinessResult.Unhealthy("The metadata group has not committed a serving range map."));
    }
}
