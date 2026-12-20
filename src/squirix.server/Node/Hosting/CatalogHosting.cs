using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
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
        if (!string.Equals(cluster.ClusterId, "cluster", StringComparison.Ordinal) &&
            (!Guid.TryParse(cluster.ClusterId, out var configured) || configured != manifest.ClusterId))
            throw new InvalidOperationException("Configured ClusterId must match the dynamic genesis manifest.");
        if (cluster is not { ReplicationEnabled: true, AutomaticFailoverEnabled: true, QuorumReadsEnabled: true } || cluster.ReplicaCount != manifest.DataReplicaCount)
            throw new InvalidOperationException("Dynamic genesis membership must match the configured data replica count, with durable replication, automatic failover and quorum reads.");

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
            RebalanceDiagnosticSlot = cluster.RebalanceDiagnosticSlot,
        };
    }

    internal static async Task<(GenesisManifest? Genesis, CatalogJoinReceipt? Joined)> ReadStartupIdentityAsync(
        SquirixServerOptions options, PersistenceOptions? persistence, CancellationToken cancellationToken)
    {
        if (!options.UsesClusterCatalog || options.Join != null)
            return default;

        if (options.GenesisManifestPath is { } file)
        {
            var directory = options.SettingsFilePath is { } settings ? Path.GetDirectoryName(settings)! : Directory.GetCurrentDirectory();
            var manifest = await CatalogGenesisStore.ReadExplicitManifestAsync(Path.GetFullPath(file, directory), cancellationToken).ConfigureAwait(false);
            if (manifest.Version == GenesisManifest.RangeVersion)
                _ = RangeGroupAdmission.Initial(manifest);
            if (persistence != null)
            {
                var data = manifest.Version == GenesisManifest.RangeVersion
                    ? RangeVolume.Preflight(persistence.DataDir, manifest.ClusterId)
                    : persistence.DataDir;
                await new CatalogGenesisStore(data).CheckFreshStartupAsync(cancellationToken).ConfigureAwait(false);
            }

            return (manifest, null);
        }

        if (persistence == null)
            throw new InvalidOperationException("Dynamic metadata startup requires persistence.");

        var cluster = RangeVolume.ReadCluster(persistence.DataDir);
        var path = cluster.HasValue ? Path.Join(persistence.DataDir, RangeVolume.DataName) : persistence.DataDir;
        var previous = await new CatalogGenesisStore(path).ReadAsync(cancellationToken).ConfigureAwait(false);
        var joined = await new CatalogJoinStore(path, rangeFormat: cluster.HasValue).ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
        if (previous != null && joined != null)
            throw new InvalidDataException("A cluster volume cannot contain both voter and joined identities.");

        var identity = previous?.Manifest ?? joined?.Manifest ??
            throw new InvalidDataException("A fresh dynamic node requires an explicit GenesisManifestPath or join settings.");
        if ((identity.Version == GenesisManifest.RangeVersion) != cluster.HasValue || (cluster.HasValue && identity.ClusterId != cluster))
            throw new InvalidDataException("The cluster identity differs from its volume descriptor.");

        return (identity, joined);
    }

    internal static void RequireRangeJoinPolicy(TopologyOptions cluster)
    {
        if (cluster is not { ReplicationEnabled: true, AutomaticFailoverEnabled: true, QuorumReadsEnabled: true, ReplicaCount: 3 or 5 })
            throw new InvalidOperationException("Joining requires RF3 or RF5 with replication, automatic failover and quorum reads.");
    }

    internal static async Task<CatalogJoinReceipt> PrepareJoinAsync(TopologyOptions cluster, CompositionArgs args, CancellationToken token)
    {
        if (args.DynamicJoin is not { } join || args.PersistenceOptions is not { } persistence ||
            !Guid.TryParse(cluster.ClusterId, out var clusterId) || clusterId == Guid.Empty)
            throw new InvalidOperationException("Joining requires a persistent volume, seed settings and the existing cluster UUID.");

        var rangeFormat = args.RangeAdmission;
        if (rangeFormat)
            RequireRangeJoinPolicy(cluster);

        var data = rangeFormat ? RangeVolume.Preflight(persistence.DataDir, clusterId) : persistence.DataDir;
        var store = new CatalogJoinStore(data, rangeFormat);
        await store.CheckFreshStartupAsync(token).ConfigureAwait(false);
        var seeds = ValidateSeeds(join.Seeds, cluster.NodeId);
        var mtls = args.MtlsOptions ?? MtlsOptionsResolver.ResolveFromEnvironment();
        ReplicationActivationGuard.ThrowIfDisallowed(cluster.ReplicaCount, true, mtls, cluster.ReplicationEnabled);
        using var loaded = args.Certificate == null ? MtlsCertificate.Load(mtls, cluster.Uri.Port, true, cluster.NodeId) : null;
        var client = new CatalogSeedClient(args.Certificate ?? loaded!, TimeProvider.System);
        using IDisposable volume = rangeFormat
            ? await RangeVolume.OpenAsync(persistence.DataDir, clusterId, token).ConfigureAwait(false)
            : RangeVolume.AcquireLegacyLock(data);
        var configured = new CatalogNodeIdentity(cluster.NodeId, Guid.Empty, join.PeerAddress, join.NativeAddress, join.RespAddress);
        var request = await store.PrepareAsync(clusterId, configured, token, cluster.ReplicaCount).ConfigureAwait(false);
        var saved = await store.ReadReceiptAsync(token).ConfigureAwait(false);
        if (saved != null)
            return saved;

        var reply = await client.JoinForAdmissionAsync(seeds, request, token).ConfigureAwait(false);
        if (reply.Status == CatalogJoinStatus.Unavailable)
            throw new IOException("No configured seed could reach the metadata leader for admission.");
        if (reply.Status == CatalogJoinStatus.Rejected)
            throw new InvalidDataException("The metadata catalog rejected the configured joining identity.");

        var receipt = await store.CompleteAsync(reply, token).ConfigureAwait(false);
        if (!rangeFormat)
            await new CatalogJoinedReplica(new CatalogCheckpointStore(data), receipt).InstallAsync(reply, token).ConfigureAwait(false);

        return receipt;
    }

    internal static void RegisterRoutes(NodeServices services, GenesisManifest manifest)
    {
        _ = services.Own(sp => new CatalogReplicaLocator(manifest, () => sp.Require<CatalogHostState>().Current));
        _ = services.Own<IReplicaGroupLocator>(static sp => sp.Require<CatalogReplicaLocator>());
        _ = services.Own<INodeLocator>(static sp => new CatalogOwnerLocator(sp.Require<CatalogHostState>()));
        _ = services.Use(RingFingerprint.FromCatalogDigest(CatalogGenesisStore.ComputeDigest(manifest)));
        _ = services.Use(new ReadinessCheck("catalog_map", static sp => new ReadyMap(sp.Require<CatalogHostState>())));
    }

    internal static void RegisterBootstrap(
        NodeServices services, string directory, GenesisManifest manifest, string localNodeId, CatalogJoinReceipt? joined, CatalogLearnerPlan? proposedMetadataLearner)
    {
        _ = services.Use(new CatalogHostState(directory, manifest, localNodeId, joined, proposedMetadataLearner));
        _ = services.Own(static sp => new CatalogHandoffEvents(sp.Require<IServerLoggerFactory>().CreateLogger(CatalogHandoffEvents.Category)));
        _ = services.Own(static sp => new CatalogHandoffLoad(
            sp.Require<TimeProvider>(), ReplicaLogCompactionPolicy.From(sp.Require<PersistenceOptions>())));
        _ = services.Own<IHandoffPeerHandler>(static sp => new CatalogHandoffParticipant(
            sp.Require<CatalogHostState>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<CatalogHandoffEvents>(),
            sp.Require<CatalogHandoffLoad>()));
        _ = services.Own(static sp => new CatalogJoinService(
            sp.Require<CatalogHostState>(), sp.Require<ReplicaGroupCommitters>(), sp.Require<VerifiedPeerCertificates>(), sp.Require<TimeProvider>()));
        _ = services.Own(static sp => new CatalogLearnerProofObserver(
            sp.Require<ReplicaGroupRegistry>(),
            sp.Require<IGroupLeaderTable>(),
            sp.Require<IReplicaBootstrapGateway>(),
            sp.Require<TopologyOptions>(),
            sp.Require<TimeProvider>()));
        _ = services.Own<IClusterDirectAuthority>(static sp =>
        {
            var catalog = sp.Require<CatalogHostState>();
            return new CatalogNativeSlotAuthority(() => catalog.Current, sp.Require<IGroupLeaderTable>(), sp.Require<CatalogLearnerProofObserver>().ObserveLeaderAsync);
        });
        _ = services.Own<IRespSlotAuthority>(static sp => new CatalogRespSlotAuthority(
            sp.Require<CatalogHostState>(), sp.Require<IGroupLeaderTable>(), sp.Require<CatalogLearnerProofObserver>(), sp.Require<OwnerRouteMetrics>(),
            sp.Require<IServerClientPool>(), sp.Require<TimeProvider>()));
        _ = services.Own<RespPeerDispatch>(static sp =>
        {
            var catalog = sp.Require<CatalogHostState>();
            var commands = sp.Require<CacheCommands>();
            var clock = sp.Require<TimeProvider>();
            return (peer, frame, token) =>
            {
                RespPeerTransport.RequireAdmission(catalog.Current, catalog.LocalNodeId, peer, frame);
                return RespPeerTransport.ReceiveAsync(frame, clock, commands.ExecuteForwardedAsync, token);
            };
        });
        _ = services.Own<IAtomicSlotRemove>(static sp => new AtomicSlotRemove(
            sp.Require<ReplicaGroupCommitters>(), sp.Require<INodeLocator>(), sp.Require<IClusterDirectAuthority>(),
            sp.Require<ReplicaGroupRegistry>().EntryPolicy.RangeCluster.HasValue));
        _ = services.Own<IClusterKeyScan>(static sp => new CatalogKeyScan(
            sp.Require<CatalogHostState>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<ICacheOwner<StoredValue>>(),
            sp.Require<INodeLocator>(),
            sp.Require<OwnerCache>().Value));
        _ = services.Own<IClusterTopologyDiscovery>(static sp => new CatalogTopologyDiscovery(
            sp.Require<CatalogHostState>(), sp.Require<IGroupLeaderTable>(), sp.Require<CatalogLearnerProofObserver>(), sp.Require<TimeProvider>()));
        _ = services.RunService(static sp => new CatalogBootstrapService(
            sp.Require<CatalogHostState>(),
            (sp.Require<ReplicaGroupRegistry>(), sp.Require<ReplicaGroupAppliers>()),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<ServerClientPool>().AddAdmittedPeer,
            sp.Require<TimeProvider>(),
            new CatalogSeedClient(sp.Require<MtlsCertificate>(), sp.Require<TimeProvider>()),
            sp.Require<CatalogLearnerProofObserver>()));
        _ = services.RunService(sp =>
        {
            var catalog = sp.Require<CatalogHostState>();
            var committers = sp.Require<ReplicaGroupCommitters>();
            var clock = sp.Require<TimeProvider>();
            var peers = new CatalogHandoffPeerClient(
                localNodeId, sp.Require<IGroupLeaderTable>(), sp.Require<IServerClientPool>(), sp.Require<IHandoffPeerHandler>(), clock);
            return new CatalogHandoffWorker(
                catalog, committers, peers, clock, sp.Require<CatalogHandoffEvents>(), sp.Require<CatalogHandoffLoad>(),
                sp.Require<TopologyOptions>(), peers.RangePeers(catalog, committers, sp.Find<RangeObservationExchange>()?.Reservations));
        });

        if (manifest.Version == GenesisManifest.RangeVersion)
        {
            _ = services.RunService(sp => new RangeRelocationWorker(sp.Require<ReplicaGroupCommitters>(),
                new CatalogHandoffPeerClient(localNodeId, sp.Require<IGroupLeaderTable>(), sp.Require<IServerClientPool>(),
                    sp.Require<IHandoffPeerHandler>(), sp.Require<TimeProvider>()),
                sp.Require<CatalogLearnerProofObserver>(), sp.Require<TimeProvider>()));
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
            if (seed == null || string.IsNullOrWhiteSpace(seed.NodeId) || string.Equals(localNode, seed.NodeId, StringComparison.Ordinal) ||
                !identities.Add(seed.NodeId) || seed.Uri is not { IsAbsoluteUri: true, Port: > 0 } address ||
                !string.Equals(address.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal) || !string.Equals(address.AbsolutePath, "/", StringComparison.Ordinal) ||
                address.UserInfo.Length != 0 || address.Query.Length != 0 || address.Fragment.Length != 0)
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

        public Task<ReadinessResult> CheckHealthAsync(CancellationToken cancellationToken) =>
            Task.FromResult(_catalog.Current?.Slots == null
                ? ReadinessResult.Unhealthy("The metadata group has not committed a serving slot map.")
                : ReadinessResult.Healthy("The metadata group has published the serving slot map."));
    }
}
