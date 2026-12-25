using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Endpoint;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

internal static class ServerHostingComposition
{
    internal const string MetricsMeterName = "Squirix";

    /// <summary>Configures node services from cluster topology and optional composition overrides.</summary>
    /// <param name="services">The server services.</param>
    /// <param name="cluster">Cluster topology configuration.</param>
    /// <param name="configure">Optional composition overrides callback.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when builder configuration finishes.</returns>
    internal static Task ConfigureBuilderAsync(
        NodeServices services,
        TopologyOptions cluster,
        Action<CompositionArgs>? configure = null,
        CancellationToken cancellationToken = default)
    {
        var args = new CompositionArgs();
        configure?.Invoke(args);
        return ConfigureBuilderAsync(services, cluster, args, cancellationToken);
    }

    internal static async Task ConfigureBuilderAsync(NodeServices services, TopologyOptions cluster, CompositionArgs args, CancellationToken cancellationToken)
    {
        if (args.DynamicJoin != null)
            args.DynamicJoinReceipt = await CatalogHosting.PrepareJoinAsync(cluster, args, cancellationToken).ConfigureAwait(false);

        args.DynamicGenesis = args.DynamicJoinReceipt?.Manifest ?? args.DynamicGenesis?.Canonicalize();
        if (args.DynamicGenesis == null && (cluster.ReplicaCount != 1 || cluster.Peers.Count != 1 ||
                                            !string.Equals(cluster.Peers[0].NodeId, cluster.NodeId, StringComparison.Ordinal) || cluster.ReplicationEnabled ||
                                            cluster.AutomaticFailoverEnabled || cluster.QuorumReadsEnabled || args.FoundationOnly))
            throw new InvalidOperationException("Replicated or multi-node hosting requires a catalog identity.");

        if (args.DynamicGenesis is { Version: GenesisManifest.RangeVersion } manifest)
        {
            if (args.Eviction?.Capacity is { } local && local != manifest.NamespaceCapacity)
                throw new InvalidOperationException("The local entry limit conflicts with the catalog namespace capacity.");
            if (manifest.NamespaceCapacity is { } limit && args.Eviction?.Capacity == null)
            {
                args.Eviction = new EvictionOptions
                {
                    Capacity = limit,
                    Policy = args.Eviction?.Policy ?? EvictionPolicyType.Lru,
                    EvictOnMemoryPressure = args.Eviction?.EvictOnMemoryPressure == true,
                };
            }
        }

        var topology = CatalogHosting.ConfigureTopology(cluster, args.DynamicGenesis, args.DynamicJoinReceipt);
        await ConfigureBuilderCoreAsync(services, topology, args, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Locks the data directory, checks the activated-topology stamp, then opens persistence and the replica group logs in the order that preserves container disposal order.</summary>
    /// <param name="services">The built service provider.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when every storage component is open.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the configured topology differs from the durable identity.</exception>
    /// <remarks>
    /// The data directory lock is taken first, so a directory held by another node is refused before anything reads or writes it; the only things changed before the stamp check are the directory, its lock file, and the modes of the node's own entries in it.
    /// The topology stamp is checked before persistence opens, so a directory the node refuses is never repaired or otherwise modified.
    /// The lock is resolved first so the container disposes it last, after the registry, the journal host and the ledger.
    /// The registry is resolved next so the container disposes it after the journal host and the ledger.
    /// Nothing here is undone on failure: the registry closes the logs it opened partially, and the container disposes every component it created, including the registry, when the application is disposed.
    /// </remarks>
    internal static async Task OpenStorageAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        var persistence = services.Find<PersistenceOptions>();
        if (persistence == null)
        {
            // Scratch reclamation must finish before a client can start its first RPC deadline.
            _ = services.Require<PayloadStore>();
            return;
        }

        // Resolved first so the container disposes the lock last, and so no other process touches the directory from here on.
        if (services.Find<RangeVolume>() is { } volume)
        {
            await volume.InitializeAsync(cancellationToken).ConfigureAwait(false);
            RestrictDirectory(services, volume.DataDirectory, false);
        }
        else
        {
            _ = services.Require<DataDirectoryLock>();
        }

        var registry = services.Find<ReplicaGroupRegistry>();
        var catalog = services.Find<CatalogHostState>();
        if (catalog == null)
        {
            if (registry != null)
                throw new InvalidOperationException("Replica storage requires a catalog identity.");

            await ValidateStandaloneStorageAsync(persistence, cancellationToken).ConfigureAwait(false);
            await EnsureNotActivatedAsync(persistence.DataDir, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await catalog.AuthorizeAsync(cancellationToken).ConfigureAwait(false);
        }

        await OpenAuthorizedStorageAsync(services, registry, catalog, cancellationToken).ConfigureAwait(false);
    }

    internal static async Task OpenAuthorizedStorageAsync(IServiceProvider services, ReplicaGroupRegistry? registry, CatalogHostState? catalog, CancellationToken cancellationToken)
    {
        _ = services.Require<PayloadStore>();
        await PersistenceServiceRegistration.OpenPersistenceAsync(services, cancellationToken).ConfigureAwait(false);
        if (registry == null)
            return;

        await registry.OpenAsync(cancellationToken, catalog?.SkipsInitialMetadataLog == true).ConfigureAwait(false);
        if (catalog != null)
            await catalog.AttachAsync(registry, services.Require<ReplicaGroupAppliers>(), cancellationToken).ConfigureAwait(false);
    }

    internal static async Task ValidateStandaloneStorageAsync(PersistenceOptions persistence, CancellationToken cancellationToken)
    {
        var genesis = await new CatalogGenesisStore(persistence.DataDir).ReadAsync(cancellationToken).ConfigureAwait(false);
        var catalog = await new CatalogCheckpointStore(persistence.DataDir).ReadAsync(cancellationToken).ConfigureAwait(false);
        if (genesis != null || catalog != null ||
            await new CatalogCheckpointStore(persistence.DataDir, CatalogCheckpointStore.LearnerName).ReadAsync(cancellationToken).ConfigureAwait(false) != null ||
            System.IO.File.Exists(System.IO.Path.Join(persistence.DataDir, CatalogJoinStore.RequestName)) ||
            System.IO.File.Exists(System.IO.Path.Join(persistence.DataDir, CatalogJoinStore.ReceiptName)))
            throw new InvalidOperationException("Data directory contains a dynamic cluster catalog. Start with its dynamic cluster configuration.");
    }

    internal static async Task ConfigureBuilderCoreAsync(NodeServices services, TopologyOptions cluster, CompositionArgs args, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(args);

        var replicated = FeatureState.Resolve(cluster, args.FoundationOnly).NetworkReplicationEnabled;
        var persistence = args.PersistenceOptions == null ? null : PersistenceOptionsResolver.Resolve(cluster, args.PersistenceOptions, replicated);
        if (persistence != null && args.DynamicGenesis is { Version: GenesisManifest.RangeVersion } range)
        {
            var root = persistence.DataDir;
            persistence = persistence with { DataDir = RangeVolume.Preflight(root, range.ClusterId) };
            _ = services.Own(_ => RangeVolume.Acquire(root, range.ClusterId));
        }

        var persistenceEnabled = persistence != null;
        var pressure = args.MemoryPressureOptions ?? OptionsResolver.Resolve(
            await PressureBootstrap.LoadAsync(cancellationToken, args.SettingsFilePath).ConfigureAwait(false),
            GcMemoryBudgetProvider.Instance);
        if (args.MemoryAccountingEnabled is { } enabled)
            pressure = pressure with { MemoryAccountingEnabled = enabled };
        PressureBootstrap.ValidateEviction(args.Eviction, pressure.MemoryAccountingEnabled);

        var (mtlsOptions, mtlsMaterial) = ResolveClusterTransportSecurity(cluster, args, persistenceEnabled);

        _ = await services.AddSquirixValidatedOptionsAsync(
            cluster,
            new ValidatedOptionsArgs
            {
                SettingsFilePath = args.SettingsFilePath,
                BackpressureOptions = args.BackpressureOptions,
                PersistenceOptions = persistence,
                MemoryPressureOptions = pressure,
                PrometheusMetricsOptions = args.PrometheusMetricsOptions,
                MtlsOptions = mtlsOptions,
                Certificate = mtlsMaterial,
            },
            cancellationToken).ConfigureAwait(false);

        RegisterRuntimeServices(
            services,
            args,
            pressure.MemoryAccountingEnabled,
            pressure.MemoryAccountingEnabled && !persistenceEnabled && !replicated ? pressure.CriticalBytes : null,
            persistenceEnabled || replicated);
        AddSquirixClusterStack(services, cluster, args);
        RegisterPersistenceAndReplication(services, cluster, persistence, args);

        RegisterCacheEndpoints(services, cluster, args, persistenceEnabled, pressure.MemoryAccountingEnabled && (persistenceEnabled || replicated));
    }

    /// <summary>
    /// Registers cluster locator, internode transport, and replication planning services.
    /// Composition root for Cluster child namespaces (parent Cluster must not reference them).
    /// </summary>
    /// <remarks>
    /// The repair service stays registered on every node, including RF=1 and foundation-only hosts: the idle
    /// service parks on its queue read without burning a thread.
    /// When background expiry is enabled, local-clock hosts remove due entries and activated hosts commit expiry tombstones.
    /// </remarks>
    /// <param name="services">Node component registrations.</param>
    /// <param name="cluster">Cluster topology configuration.</param>
    /// <param name="args">Hosting composition overrides for this node.</param>
    private static void AddSquirixClusterStack(NodeServices services, TopologyOptions cluster, CompositionArgs args)
    {
        var feature = FeatureState.Resolve(cluster, args.FoundationOnly);
        var catalog = args.DynamicGenesis != null;
        _ = services.AddSquirixClusterLocator(cluster, EntryLimits.ValueBytes(feature.NetworkReplicationEnabled), catalog);
        _ = services.AddSquirixClusterTransport(cluster, null, (args.BackpressureOptions ?? new AdmissionOptions()).MaxInFlight);
        _ = services.AddSquirixClusterReplication(cluster, args.FoundationOnly, catalog);
        if (args.DynamicGenesis is { } manifest)
            CatalogHosting.RegisterRoutes(services, manifest);
        else
            _ = services.Use(new ReadinessCheck("ring_agreement", static sp => new RingAgreementHealthCheck(sp.Require<RingAgreement>())));

        RegisterLocalCacheMaintenance(services, args, feature);

        if (!args.FoundationOnly && cluster.ReplicaCount <= 1)
            return;
        _ = services.Own(static sp => new SquirixReplicationServiceAdapter(
            sp.Require<TopologyOptions>(),
            sp.Require<MtlsOptions>(),
            sp.Find<VerifiedPeerCertificates>(),
            sp.Find<ReplicaGroupRegistry>(),
            sp.Find<IReplicaMembership>(),
            sp.Find<ReplicaTransferReceiver>(),
            sp.Find<ICriticalMemoryPressureReader>())
        {
            VoluntaryTransfer = sp.Find<CatalogHostState>() is { } catalog
                ? (group, source, target, term, intent) => RangeLeadershipDriver.Authorize(catalog.Current, group, source, target, term, intent)
                : null,
        });
        _ = services.Own(static sp => new ReplicaRpcGateway(sp.Require<IServerClientPool>()));
        _ = services.Own<IReplicaRpcGateway>(static sp => sp.Require<ReplicaRpcGateway>());
        _ = services.Own<IReplicaVoteGateway>(static sp => sp.Require<ReplicaRpcGateway>());
        _ = services.Own<IReplicaBootstrapGateway>(static sp => new ReplicaBootstrapRpcGateway(sp.Require<IServerClientPool>()));
        _ = services.Own<IReplicaTransferGateway>(static sp => new ReplicaTransferRpcGateway(sp.Require<IServerClientPool>()));
    }

    private static void RegisterLocalCacheMaintenance(NodeServices services, CompositionArgs args, FeatureState feature)
    {
        // Activated hosts expire entries through committed records and the replica sweep; every other host expires by its local clock.
        if (feature != FeatureState.Activated && args.ExpirationSweepInterval is { } interval)
        {
            _ = services.RunService(sp => new LocalExpirationSweepService(
                sp.Require<ICacheExpiredKeys>(),
                sp.Require<TimeProvider>(),
                sp.Require<IServerLoggerFactory>().CreateLogger<LocalExpirationSweepService>())
            {
                Interval = interval,
            });
        }

        if (args.Eviction?.EvictOnMemoryPressure == true)
        {
            _ = services.RunService(sp => new MemoryEvictionService(
                sp.Require<ICacheOwner<StoredValue>>(),
                sp.Require<IMemoryPressureStateEvaluator>(),
                sp.Require<OwnerCache>().Value,
                feature.NetworkReplicationEnabled ? sp.Require<ReplicaGroupCommitters>() : null,
                sp.Require<TimeProvider>(),
                sp.Require<IServerLoggerFactory>().CreateLogger<MemoryEvictionService>()));
        }
    }

    private static void RegisterCacheEndpoints(NodeServices services, TopologyOptions cluster, CompositionArgs args, bool persistenceEnabled, bool admitBeforeCommit)
    {
        // A cluster owner can receive RESP operations through a peer while its own RESP listener is disabled.
        var orderedReadCacheName = args.RespUri != null || cluster.Peers.Count > 1 ? CacheCommands.CacheName : null;
        _ = services.AddSquirixCachePipeline(persistenceEnabled, args.MetricsEnabled, admitBeforeCommit, orderedReadCacheName);
        _ = services.AddSquirixNodeEndpointServices(persistenceEnabled);
        var authEnabled = services.AddSquirixSecurityServices(args.SecurityOptions);
        ExternalAccessSecurity.EnsureDataPlaneAuthenticatedForListenUri(cluster.Uri, authEnabled);
        if (args.RespUri is { } respUri)
            ExternalAccessSecurity.EnsureDataPlaneAuthenticatedForListenUri(respUri, authEnabled);
        _ = services.AddSquirixFrameworkServices();
        _ = services.Own(static sp => new LargeCacheRequests(sp.Require<FeatureState>().NetworkReplicationEnabled, sp.Require<PressureOptions>().MaxEstimatedCacheBytes));
        _ = services.Own(sp => new NativeClientService(
            sp,
            cluster,
            FeatureState.Resolve(cluster, args.FoundationOnly).NetworkReplicationEnabled,
            args.ManagementUri,
            args.ServerCertificate,
            args.RespUri));
        _ = services.RunService(static sp => sp.Require<NativeClientService>());
    }

    private static void RegisterRuntimeServices(NodeServices services, CompositionArgs args, bool memoryAccountingEnabled, long? localWriteLimit, bool committedApply)
    {
        if (args.MetricsEnabled)
        {
            _ = services.Own(static _ => new Meter(MetricsMeterName));
            _ = services.Own(static sp => new PrometheusMetricsScraper(sp.Require<Meter>()));
        }

        if (args.Eviction != null)
            _ = services.Use(args.Eviction);
        _ = services.AddSquirixRuntimeServices(args.MetricsEnabled, memoryAccountingEnabled, localWriteLimit, committedApply);
    }

    /// <summary>Refuses an RF=1 start on a data directory activated for replication.</summary>
    /// <param name="dataDir">Exclusive node data directory.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the directory carries no activated topology stamp.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the directory carries an activated topology stamp.</exception>
    /// <exception cref="System.IO.InvalidDataException">Thrown when the stamp is corrupt or unsupported.</exception>
    /// <remarks>
    /// Only RF&gt;1 activation writes the stamp, so any stamp means the directory holds replica group logs that an
    /// RF=1 node would silently ignore. Runs before storage opens.
    /// </remarks>
    private static async Task EnsureNotActivatedAsync(string dataDir, CancellationToken cancellationToken)
    {
        var stamped = await new ActivatedTopologyStampStore(dataDir).ReadAsync(cancellationToken).ConfigureAwait(false);
        if (stamped == null)
            return;

        throw new InvalidOperationException(
            $"Data directory was activated for replica count {stamped.ReplicaCount.ToString(CultureInfo.InvariantCulture)} " +
            $"(generation {stamped.Generation.ToString(CultureInfo.InvariantCulture)}); starting it as RF=1 is not supported in this release. " +
            "Start the node with the replica count the directory was activated with, or on an empty data directory.");
    }

    /// <summary>Takes the data directory lock, restricts the entries it already holds to the owner, and warns when the operating system does not enforce the lock.</summary>
    /// <param name="sp">The service provider.</param>
    /// <param name="dataDir">The data directory path.</param>
    /// <returns>The held lock.</returns>
    private static DataDirectoryLock AcquireDataDirectoryLock(IServiceProvider sp, string dataDir)
    {
        var directoryLock = RangeVolume.AcquireLegacyLock(dataDir);
        try
        {
            RestrictDirectory(sp, directoryLock.Directory, !directoryLock.IsEnforced);

            return directoryLock;
        }
        catch
        {
            directoryLock.Dispose();
            throw;
        }
    }

    private static void RestrictDirectory(IServiceProvider sp, string directory, bool warnAboutLock)
    {
        var logger = sp.Require<IServerLoggerFactory>().CreateLogger<DataDirectoryLock>();
        var tightened = DataDirectoryPermissions.TightenExisting(directory);
        if (tightened.Tightened > 0)
            StorageLog.DataDirectoryPermissionsTightened(logger, directory, tightened.Tightened);

        if (tightened.RootRefused)
            StorageLog.DataDirectoryRootNotRestricted(logger, directory);

        if (warnAboutLock)
            StorageLog.DataDirectoryLockNotEnforced(logger, directory);
    }

    /// <summary>Registers persistence, follower-group storage, and the replica group registry on the service collection.</summary>
    /// <param name="services">Node component registrations.</param>
    /// <param name="cluster">Cluster topology configuration.</param>
    /// <param name="persistence">Resolved persistence options; <see langword="null" /> when persistence is disabled.</param>
    /// <param name="args">Composition arguments.</param>
    /// <exception cref="InvalidOperationException">Catalog genesis was requested without persistence.</exception>
    private static void RegisterPersistenceAndReplication(NodeServices services, TopologyOptions cluster, PersistenceOptions? persistence, CompositionArgs args)
    {
        if (persistence == null)
        {
            if (args.DynamicGenesis != null)
                throw new InvalidOperationException("Dynamic metadata genesis requires a persistent data directory.");
            return;
        }

        // Registered before every storage component: the container disposes in reverse order of creation, so the lock is released last.
        if (args.DynamicGenesis?.Version != GenesisManifest.RangeVersion)
            _ = services.Own(sp => AcquireDataDirectoryLock(sp, persistence.DataDir));
        _ = services.AddPersistenceServices(persistence, args.WaitForRecovery, args.MetricsEnabled);

        if (args.DynamicGenesis is { } genesis)
            ReplicaGroups.Register(services, cluster, persistence, genesis, args);
    }

    private static (MtlsOptions Options, MtlsCertificate Material) ResolveClusterTransportSecurity(TopologyOptions cluster, CompositionArgs args, bool persistenceEnabled)
    {
        var uri = cluster.Uri;
        ValidateTransportUri(uri);
        var requiresInterNodeMtls = MtlsTopology.RequiresInterNodeMtls(cluster);
        var mtlsOptions = args.MtlsOptions ?? MtlsOptionsResolver.ResolveFromEnvironment();

        ValidateClusterTopology(cluster);
        ReplicationActivationGuard.ThrowIfDisallowed(cluster.ReplicaCount, persistenceEnabled, mtlsOptions, cluster.ReplicationEnabled);

        var certificate = args.Certificate ?? MtlsCertificate.Load(mtlsOptions, uri.Port, requiresInterNodeMtls, cluster.NodeId);
        return (mtlsOptions, certificate);
    }

    private static void ValidateTransportUri(Uri uri)
    {
        if (!uri.IsAbsoluteUri || uri.Scheme is not ("https" or "tcp"))
            throw new InvalidOperationException("Squirix transport requires a TCP or HTTPS endpoint.");
    }

    private static void ValidateClusterTopology(TopologyOptions cluster)
    {
        // Refuse an invalid topology while the builder is configured, before the mapped host opens or writes any storage.
        if (!TopologyValidator.TryValidate(cluster, out var topologyFailures))
            throw new InvalidOperationException(string.Join("; ", topologyFailures));

        var groupIdFailures = new List<string>();
        ReplicaGroupIdLimit.CollectFailures(groupIdFailures, cluster);
        if (groupIdFailures.Count > 0)
            throw new InvalidOperationException(string.Join("; ", groupIdFailures));
    }

    [Immutable]
    internal sealed record ReplicaGroupActivation(ImmutableArray<byte> FingerprintBytes);

    internal static class ReplicaGroups
    {
        internal static void Register(NodeServices services, TopologyOptions cluster, PersistenceOptions persistence, GenesisManifest genesis, CompositionArgs args)
        {
            var joined = args.DynamicJoinReceipt;
            var activation = new ReplicaGroupActivation([.. Convert.FromHexString(CatalogGenesisStore.ComputeDigest(genesis))]);
            _ = services.Use(activation);
            _ = services.Own(sp => CreateReplicaGroupRegistry(sp, cluster, persistence.DataDir, activation, (genesis, joined != null)));
            _ = services.Own<IReplicaMembership>(static sp => sp.Require<CatalogReplicaLocator>());
            RegisterLeaders(services);
            CatalogHosting.RegisterBootstrap(services, persistence.DataDir, genesis, cluster.NodeId, joined, args.MetadataReplacement);
            RegisterWorkers(services);
            AddReplicaElection(services);
            if (genesis.Version != GenesisManifest.RangeVersion)
                return;
            _ = services.Own(static sp => new RangeTelemetry(sp.Require<TimeProvider>()));
            _ = services.Own<IRangeDemandMeter>(static sp => sp.Require<RangeTelemetry>());
            _ = services.Own(static sp => new RangeObservationExchange(
                sp.Require<CatalogHostState>(),
                sp.Require<ReplicaGroupRegistry>(),
                sp.Require<RangeTelemetry>(),
                sp.Require<IServerClientPool>(),
                sp.Require<TimeProvider>()));
            _ = services.Own<IRangeObservationPeer>(static sp => sp.Require<RangeObservationExchange>());
            _ = services.Own(static sp => new RangeAdaptivePlanner(sp.Require<TimeProvider>()));
            _ = services.RunService(static sp => new RangePlacementWorker(
                sp.Require<TimeProvider>(),
                sp.Require<CatalogHostState>(),
                sp.Require<ReplicaGroupRegistry>(),
                sp.Require<RangeObservationExchange>(),
                sp.Require<RangeAdaptivePlanner>(),
                sp.Require<ReplicaGroupCommitters>()));
            _ = services.Own(static sp =>
            {
                var payloads = sp.Require<PayloadStore>();
                return new RangeResourceSampler(
                    sp.Require<TimeProvider>(),
                    sp.Find<ReplicaGroupRegistry>(),
                    sp.Find<IReplicaStatusSource>(),
                    sp.Find<IReplicaRpcGateway>(),
                    () => payloads.BackingStore?.AllocatedBackingBytes ?? 0,
                    sp.Require<CatalogHostState>());
            });
            _ = services.Own(static sp => new RangeStorageSampler(new AcorinStorageReader(sp.Require<NodeCache<SlotValue>>()), sp.Require<TimeProvider>()));
            _ = services.RunService(static sp => new RangeTelemetryWorker(
                sp.Require<TopologyOptions>().NodeId,
                sp.Require<TimeProvider>(),
                () => sp.Require<CatalogHostState>().Current,
                sp.Require<RangeTelemetry>(),
                sp.Require<RangeResourceSampler>().CaptureAsync,
                sp.Require<RangeStorageSampler>().CaptureAsync));
        }

        internal static void RegisterLeaders(NodeServices services)
        {
            _ = services.ReplaceFactory<IGroupLeaderTable>(static sp => new ReplicaLeaderTable(
                sp.Require<ReplicaGroupRegistry>(),
                sp.Require<TopologyOptions>().NodeId,
                sp.Require<IReplicaGroupLocator>()));
            _ = services.Own(static sp => CreateReplicaGroupCommitters(sp, sp.Require<ReplicaGroupActivation>().FingerprintBytes));
        }

        internal static void RegisterWorkers(NodeServices services)
        {
            AddReplicaGroupAppliers(services);
            AddReplicaGroupReadiness(services);
            _ = services.RunService(static sp => new ReplicaApplyService(
                sp.Require<ReplicaGroupRegistry>(),
                sp.Require<ReplicaGroupAppliers>(),
                sp.Require<ReplicaGroupCommitters>(),
                sp.Require<IJournalCoordinator>(),
                sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaApplyService>(),
                sp.Require<TimeProvider>()));
            _ = services.Use(new ReplicaLogCompactionOptions());
            ReplicaStatusRegistration.Add(services);
        }

        internal static void AddDataGroupMaintenance(NodeServices services, TimeSpan? sweepInterval)
        {
            _ = services.RunService(static sp => new ReplicaLogCompactionService(
                sp.Require<ReplicaGroupCommitters>(),
                sp.Require<IJournalCoordinator>(),
                (sp.Require<ReplicaLogCompactionOptions>(), ReplicaLogCompactionPolicy.From(sp.Require<PersistenceOptions>())),
                sp.Require<ReplicationMetrics>(),
                (sp.Require<ReplicaGroupAppliers>(), sp.Require<ReplicaGroupRegistry>()),
                sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaLogCompactionService>(),
                sp.Require<TimeProvider>()));

            if (sweepInterval is { } interval)
            {
                _ = services.RunService(sp => new ReplicaExpirationSweepService(
                    sp.Require<ReplicaGroupCommitters>(),
                    sp.Require<ICacheExpiredKeys>(),
                    sp.Require<INodeLocator>(),
                    sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaExpirationSweepService>())
                {
                    Interval = interval,
                });
            }
        }

        /// <summary>Registers the election drivers of the served groups, which hand won terms to the committers.</summary>
        /// <param name="services">Node component registrations.</param>
        internal static void AddReplicaElection(NodeServices services) => _ = services.RunService(static sp =>
        {
            var activation = sp.Require<ReplicaGroupActivation>();
            var topology = sp.Require<TopologyOptions>();
            return new ReplicaElectionService(
                sp.Require<ReplicaGroupRegistry>(),
                sp.Require<IReplicaGroupLocator>(),
                sp.Require<IReplicaVoteGateway>(),
                sp.Require<ReplicaGroupCommitters>(),
                (activation.FingerprintBytes.AsMemory(), topology.ConfigurationGeneration, topology.NodeId),
                sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaElectionService>())
            {
                HostStopping = sp.Require<INodeLifetime>().ApplicationStopping,
            };
        });

        /// <summary>Creates the committer of a group this node leads.</summary>
        /// <param name="sp">The service provider.</param>
        /// <param name="fingerprint">The replica identity fingerprint.</param>
        /// <param name="groupId">The led group.</param>
        /// <param name="election">The election state the committer leads by; <see langword="null" /> for the own group led statically.</param>
        /// <returns>The committer.</returns>
        internal static ReplicaGroupCommitter CreateCommitter(IServiceProvider sp, ImmutableArray<byte> fingerprint, string groupId, ReplicaGroupState? election)
        {
            var topology = sp.Require<TopologyOptions>();
            var physical = sp.Require<ICacheOwner<StoredValue>>();
            var catalog = sp.Find<CatalogHostState>();
            return new ReplicaGroupCommitter(
                sp.Require<ReplicaGroupRegistry>(),
                sp.Require<IReplicaGroupLocator>(),
                sp.Require<IReplicaRpcGateway>(),
                sp.Require<OwnerCache>().Value,
                (groupId, topology.NodeId),
                new ReplicaTopologyStamp(fingerprint.AsMemory(), topology.ConfigurationGeneration),
                sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaGroupCommitter>())
            {
                ReadCatalog = catalog == null ? null : () => catalog.Current,
                HandoffDurability = catalog == null ? null : sp.Require<IJournalCoordinator>(),
                TrackMemberPressure = sp.Require<PressureOptions>().MemoryAccountingEnabled,
                InspectGrant = physical.HasCapacity ? physical.InspectGrant : null,
                SelectCapacityVictim = physical.HasCapacity ? physical.SelectCapacityVictim : null,
                ReplacementAdmission = sp.Find<ReplacementAdmission<StoredValue>>(),
                Recovery = sp.Require<IJournalCoordinator>(),
                Applier = sp.Require<ReplicaGroupAppliers>().For(groupId),
                Clock = sp.Require<TimeProvider>(),

                // The commit and shutdown budgets run on the system clock, so a host clock that never advances cannot park a commit or a dispose.
                BudgetTimeProvider = TimeProvider.System,
                ShutdownTimeProvider = TimeProvider.System,
                Election = election,
                Metrics = sp.Require<ReplicationMetrics>(),

                // A led group waits at most one maintenance interval for its followers and its commit gate, so a stalled group holds back no other.
                CompactionWaitBudget = sp.Require<ReplicaLogCompactionOptions>().Interval,
            };
        }

        /// <summary>Returns the settings of the replica group logs: the idempotency window of the replication policy and the host clock.</summary>
        /// <param name="sp">The service provider.</param>
        /// <param name="nodeId">The local authenticated node identifier.</param>
        /// <returns>The follower log settings.</returns>
        /// <remarks>The policy values are hashed into the topology fingerprint, so every member of a group keeps outcomes for the same window.</remarks>
        internal static FollowerLogOptions ReplicaGroupLogOptions(IServiceProvider sp, string nodeId) => new()
        {
            LocalNodeId = nodeId,
            IdempotencyCapacity = PolicyOptions.RfIdempotencyMaxInFlightRecords,
            IdempotencyRetention = TimeSpan.FromTicks(PolicyOptions.RfIdempotencyRetentionTicks),
            IdempotencyMinRetention = TimeSpan.FromTicks(PolicyOptions.RfIdempotencyMinRetentionTicks),
            IdempotencyMaxOutcomeBytes = PolicyOptions.RfIdempotencyMaxOutcomeBytes,
            TimeProvider = sp.Require<TimeProvider>(),

            // The shutdown budget runs on the system clock, so a host clock that never advances cannot park a dispose.
            ShutdownTimeProvider = TimeProvider.System,
        };

        /// <summary>Registers the appliers of every served group, which the committers of the led groups and the apply loops of the others drive.</summary>
        /// <param name="services">Node component registrations.</param>
        private static void AddReplicaGroupAppliers(NodeServices services) => _ = services.Own(static sp => new ReplicaGroupAppliers(
            sp.Require<ReplicaGroupRegistry>(),
            sp.Require<OwnerCache>().Value,
            sp.Require<TopologyOptions>().NodeId,
            sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaGroupAppliers>(),
            sp.Require<ReplicationMetrics>(),
            sp.Require<INodeLocator>(),
            (sp.Find<CatalogHostState>() is { } catalog ? () => catalog.Current : null,
                sp.Require<ReplicaGroupRegistry>().EntryPolicy.RangeCluster is not null
                    ? new RangeTransferPayload(
                        sp.Require<NodeCache<SlotValue>>().RangeKeys(),
                        sp.Require<ICacheRawReader<StoredValue>>(),
                        sp.Require<OwnerCache>().Value as IReplicaCacheMutations<StoredValue> ?? ThrowHelper.Throw<IReplicaCacheMutations<StoredValue>>(new InvalidCastException()),
                        sp.Require<RangeHandoffEvents>())
                    : null, sp.Find<CatalogHandoffLoad>() is { } load
                        ? new RangeHostWork(refresh => load.ObserveHost(sp.Require<ReplicaGroupCommitters>(), refresh), sp.Require<TimeProvider>())
                        : null))
        {
            Durability = sp.Require<IJournalCoordinator>(),
            Telemetry = sp.Find<RangeTelemetry>(),
        });

        /// <summary>Registers the verification of the followers of the led groups, with its retry schedule.</summary>
        /// <param name="services">Node component registrations.</param>
        /// <remarks>The readiness service sends the state transfers, so their registrations come with it.</remarks>
        private static void AddReplicaGroupReadiness(NodeServices services)
        {
            ReplicaTransferRegistration.Add(services);
            _ = services.RunService(static sp => new ReplicaGroupReadinessService(
                sp.Require<ReplicaGroupCommitters>(),
                sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaGroupReadinessService>(),
                sp.Require<TimeProvider>(),
                sp.Require<ReplicaCatchUpMetrics>(),
                sp.Require<ReplicaStateTransfers>())
            {
                Options = sp.Find<ReplicaReadinessOptions>() ?? new ReplicaReadinessOptions(),
            });
        }

        /// <summary>Creates the committers of the groups this node leads: only groups with elected authority.</summary>
        /// <param name="sp">The service provider.</param>
        /// <param name="fingerprint">The replica identity fingerprint.</param>
        /// <returns>The committers, which own the disposal of each committer.</returns>
        private static ReplicaGroupCommitters CreateReplicaGroupCommitters(IServiceProvider sp, ImmutableArray<byte> fingerprint)
        {
            var topology = sp.Require<TopologyOptions>();
            var owners = sp.Require<INodeLocator>();
            var clock = sp.Require<TimeProvider>();

            var registry = sp.Require<ReplicaGroupRegistry>();
            return new ReplicaGroupCommitters(
                groupId => CreateCommitter(sp, fingerprint, groupId, registry.StateFor(groupId)),
                sp.Require<IGroupLeaderTable>(),
                topology.NodeId,
                owners,
                clock)
            {
                // The receiver is resolved when a leadership starts: it depends on the committers through the state sink.
                BeforeLeading = (groupId, cancellationToken) => sp.Require<ReplicaTransferReceiver>().ReleaseAsync(groupId, cancellationToken),
            };
        }

        /// <summary>Creates the registry of the groups this node serves, with the election timing and clock of the host.</summary>
        /// <param name="sp">The service provider.</param>
        /// <param name="cluster">Cluster topology configuration.</param>
        /// <param name="dataDir">Exclusive node data directory.</param>
        /// <param name="activation">The activated topology fingerprint.</param>
        /// <param name="mode">The metadata configuration and whether this host joined as a nonvoter.</param>
        /// <returns>The registry; its logs open in <see cref="OpenStorageAsync" />.</returns>
        private static ReplicaGroupRegistry CreateReplicaGroupRegistry(
            IServiceProvider sp,
            TopologyOptions cluster,
            string dataDir,
            ReplicaGroupActivation activation,
            (GenesisManifest Genesis, bool Joined) mode)
        {
            var genesis = mode.Genesis;
            var groups = !mode.Joined && genesis.IsVoter(cluster.NodeId) ? new[] { CatalogLogCommand.GroupId } : [];
            return new ReplicaGroupRegistry(
                dataDir,
                groups,
                GenesisManifest.MetadataVoters,
                activation.FingerprintBytes.AsMemory(),
                cluster.ConfigurationGeneration,
                sp.Require<IServerLoggerFactory>(),
                ReplicaGroupLogOptions(sp, cluster.NodeId))
            {
                Election = sp.Find<ElectionTimerOptions>() ?? new ElectionTimerOptions(),
                ElectionClock = sp.Require<TimeProvider>(),
                QuorumReads = true,
                EntryPolicy = new ReplicaEntryPolicy(genesis.ClusterId, genesis.Version == GenesisManifest.RangeVersion, genesis.DataReplicaCount),
                ExplicitMetadataGenesis = true,
                MetadataGenesisVoters = sp.Require<CatalogReplicaLocator>().GetInitialMetadataVoters(),
            };
        }
    }

    private static class PersistenceOptionsResolver
    {
        internal static PersistenceOptions Resolve(TopologyOptions cluster, PersistenceOptions source, bool replicated)
        {
            ArgumentNullException.ThrowIfNull(cluster);
            ArgumentNullException.ThrowIfNull(source);

            var dataDir = string.IsNullOrWhiteSpace(source.DataDir) ? DefaultDataDirectory.Resolve(cluster.ClusterId, cluster.NodeId) : source.DataDir;
            return source with { DataDir = dataDir, ValueLimitBytes = EntryLimits.ValueBytes(replicated) };
        }
    }
}
