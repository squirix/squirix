using System;
using System.Diagnostics.Metrics;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Snapshot;

namespace Squirix.Server.Node.Hosting;

internal static class RuntimeServiceRegistration
{
    extension(NodeServices services)
    {
        internal NodeServices AddSquirixRuntimeServices(bool metricsEnabled, bool memoryAccountingEnabled, long? localWriteLimit, bool committedApply)
        {
            _ = services.Own<IBackpressureClientIdResolver>(static sp => sp.Require<AdmissionOptions>().HasPerClientLimits
                ? new BinaryClientIdResolver()
                : SharedClientIdResolver.Instance);
            _ = services.Own<IBackpressureGate>(static sp => new AdmissionGate(
                sp.Require<AdmissionOptions>(),
                sp.Require<BackpressureMetrics>(),
                sp.Require<TimeProvider>()));
            _ = services.AddObservabilityServices();
            if (memoryAccountingEnabled)
                _ = services.AddMemoryAccountingServices();
            _ = services.AddLocalCacheServices(memoryAccountingEnabled, localWriteLimit, committedApply);

            if (metricsEnabled)
                _ = services.AddMetricsHostedServices(memoryAccountingEnabled);
            _ = services.Own<ICacheRecovery<StoredValue>>(static sp => sp.Require<ICacheOwner<StoredValue>>());
            _ = services.Own<ICacheSnapshotReader<StoredValue>>(static sp => sp.Require<ICacheOwner<StoredValue>>());
            _ = services.Own<ISnapshotEntryCapture>(static sp => new CacheSnapshotCapture(
                sp.Require<ICacheSnapshotReader<StoredValue>>(),
                sp.Require<CacheExpiryAuthority>()));

            _ = services.AddRequestRoutingServices();

            return services;
        }

        private NodeServices AddRequestRoutingServices()
        {
            _ = services.Own(static sp => CreateOwnerRouter(sp));
            _ = services.Own(static sp => new OwnerRpcForwarder(
                sp.Require<IServerClientPool>(),
                sp.Require<IBackpressureGate>(),
                sp.Require<IBackpressureClientIdResolver>(),
                sp.Require<RingAgreement>(),
                sp.Require<FeatureState>().NetworkReplicationEnabled));
            _ = services.Own(static sp => new RoutedCacheOperations<StoredValue>(
                sp.Require<IInboundEndpointCacheOperations<StoredValue>>(),
                sp.Require<OwnerRouter>(),
                sp.Require<OwnerRpcForwarder>(),
                sp.Require<FeatureState>().NetworkReplicationEnabled,
                sp.Require<TimeProvider>(),
                sp.Require<IDistributedCacheAccess>(),
                sp.Find<IJournalCoordinator>()));
            _ = services.Own(static sp => sp.Require<IInboundEndpointCacheOperations<StoredValue>>().ForCache(ServerCacheNames.DefaultNamespace));

            return services;
        }

        private NodeServices AddMemoryAccountingServices()
        {
            _ = services.Own<IMemoryPressureStateEvaluator>(static sp => new StateEvaluator(sp.Require<PressureOptions>()));
            _ = services.Own(static sp => new MemoryUsageAccounting(sp.Require<ICacheStats>()));
            _ = services.Own<IMemoryUsageAccounting>(static sp => sp.Require<MemoryUsageAccounting>());
            _ = services.Own(static sp => new PressureGate(
                sp.Require<IMemoryPressureStateEvaluator>(),
                sp.Require<IMemoryUsageAccounting>(),
                sp.Require<TopologyOptions>().NodeId,
                sp.Find<Meter>()));
            _ = services.Own(static sp => new ReplacementAdmission<StoredValue>(
                sp.Require<PressureGate>(),
                sp.Require<IAdmissionSizeEstimator<StoredValue>>()));
            _ = services.Own<ICriticalMemoryPressureReader>(static sp => new CriticalMemoryPressureReader(
                sp.Require<IMemoryPressureStateEvaluator>(),
                sp.Require<IMemoryUsageAccounting>()));
            return services;
        }

        private NodeServices AddMetricsHostedServices(bool memoryAccountingEnabled)
        {
            _ = services.RunService(static sp => new ItemsGaugeReporterService(sp.Require<ICacheStats>(), sp.Require<Meter>()));
            if (!memoryAccountingEnabled)
                return services;

            _ = services.Own(static sp => new MemoryPressureMetrics(sp.Require<Meter>()));
            _ = services.RunService(static sp => new MemoryPressureMetricsService(
                sp.Require<TopologyOptions>(),
                sp.Require<IMemoryUsageAccounting>(),
                sp.Require<IMemoryPressureStateEvaluator>(),
                sp.Require<MemoryPressureMetrics>()));
            return services;
        }

        private NodeServices AddLocalCacheServices(bool memoryAccountingEnabled, long? localWriteLimit, bool committedApply)
        {
            services.UseDefault(new EvictionOptions());
            if (memoryAccountingEnabled)
                _ = services.Own<IAdmissionSizeEstimator<StoredValue>>(static sp => AdmissionSizeEstimator<StoredValue>.ForEviction(new AdmissionSizeEstimator<StoredValue>(), sp.Require<EvictionOptions>()));

            // Default server clock. Tests may register a fake TimeProvider that overrides this, so cache
            // expiration can be advanced deterministically instead of relying on real-time delays.
            _ = services.Use(TimeProvider.System);

            // Who decides expiry, read by the cache, its snapshots and recovery alike. FeatureState is the single
            // source of truth: on network-replication-activated hosts only committed records remove an entry, so the leader decides expiry;
            // RF=1 and foundation-only hosts keep the local clock.
            _ = services.Own(static sp => sp.Require<FeatureState>().NetworkReplicationEnabled ? CacheExpiryAuthority.CommittedRecords : CacheExpiryAuthority.LocalClock);
            _ = services.Own(sp => PayloadStore.Create(
                new DiagnosticSinkAdapter(sp.Require<IServerLoggerFactory>().CreateLogger<PayloadStore>()),
                allowResidentFallback: committedApply));
            _ = services.Own(sp => new NodeCache<SlotValue>(
                sp.Require<TimeProvider>(),
                memoryAccountingEnabled ? EntrySizeEstimator<SlotValue>.ForEviction(new EntrySizeEstimator<SlotValue>(), ToAdmissionBounds(sp.Require<EvictionOptions>())) : null,
                (sp.Require<PayloadStore>(), sp.Find<CatalogHostState>() != null),
                ToAdmissionBounds(sp.Require<EvictionOptions>()),
                ToDeadlineAuthority(sp.Require<CacheExpiryAuthority>()),
                sp.Require<EvictionOptions>().Capacity != null || (sp.Require<EvictionOptions>().EvictOnMemoryPressure && sp.Require<FeatureState>().NetworkReplicationEnabled) ? GroupForKey(sp.Require<INodeLocator>()) : null,
                localWriteLimit));
            _ = services.Own<AcorinCacheAdapter<StoredValue>>(static sp => new AcorinCacheAdapter<StoredValue>(sp.Require<NodeCache<SlotValue>>(), sp.Require<TimeProvider>(), sp.Require<PayloadStore>()));
            _ = services.Own<ICacheOwner<StoredValue>>(static sp => sp.Require<AcorinCacheAdapter<StoredValue>>());
            _ = services.Own<ICacheStore<StoredValue>>(static sp => sp.Require<ICacheOwner<StoredValue>>());
            _ = services.Own<ICacheReadOperations<StoredValue>>(static sp => sp.Require<ICacheOwner<StoredValue>>());
            _ = services.Own<ICacheMutationOperations<StoredValue>>(static sp => sp.Require<ICacheOwner<StoredValue>>());
            _ = services.Own<ICacheStats>(static sp => sp.Require<ICacheOwner<StoredValue>>());
            _ = services.Own<ICacheRawReader<StoredValue>>(static sp => sp.Require<ICacheOwner<StoredValue>>().RawReader);
            _ = services.Own<ICacheExpiredKeys>(static sp => sp.Require<ICacheOwner<StoredValue>>().ExpiredKeys);
            return services;
        }

        private NodeServices AddObservabilityServices()
        {
            // The per-host Meter instance is owned by the host composition, which registers it through the factory
            // overload (so the node disposes it on shutdown) before AddSquirixRuntimeServices runs. This
            // method only registers the metrics types against that shared meter.
            _ = services.Own(static sp => BackpressureMetrics.Create(sp.Find<Meter>()));
            _ = services.Own(static sp => new ReplicationMetrics(sp.Find<Meter>()));
            _ = services.Own(static sp => new ReplicaCatchUpMetrics(sp.Find<Meter>()));
            _ = services.Own(static sp => new ServerCallPolicyMetrics(sp.Find<Meter>()));
            _ = services.Own(static sp => new ServerClientPoolMetrics(sp.Find<Meter>()));
            _ = services.Own(static sp => new OwnerRouteMetrics(sp.Find<Meter>()));
            _ = services.Own(static sp => new ServerRpcTimeoutMetrics(sp.Find<Meter>()));
            _ = services.Own(static sp => new ServerCallPolicyInstrumentation(
                sp.Require<ServerCallPolicyMetrics>(),
                sp.Require<ServerRpcTimeoutMetrics>()));
            return services;
        }
    }

    private static Func<string, string, string> GroupForKey(INodeLocator owners) => owners.GetOwner;

    private static AdmissionBounds ToAdmissionBounds(EvictionOptions options) => new()
    {
        Capacity = options.Capacity,
        EvictOnMemoryPressure = options.EvictOnMemoryPressure,
        Policy = options.Policy switch
        {
            EvictionPolicyType.Lru => ReplacementPolicy.Lru,
            EvictionPolicyType.Fifo => ReplacementPolicy.Fifo,
            EvictionPolicyType.Lfu => ReplacementPolicy.Lfu,
            _ => throw new ArgumentOutOfRangeException(nameof(options)),
        },
    };

    private static DeadlineAuthority ToDeadlineAuthority(CacheExpiryAuthority authority) => authority switch
    {
        CacheExpiryAuthority.LocalClock => DeadlineAuthority.LocalClock,
        CacheExpiryAuthority.CommittedRecords => DeadlineAuthority.CommittedRecords,
        _ => throw new ArgumentOutOfRangeException(nameof(authority)),
    };

    /// <summary>Creates the router of single-key RPCs over the leader table of the node.</summary>
    /// <param name="sp">The service provider.</param>
    /// <returns>The router; it waits for a leader at most as long as the election options allow.</returns>
    private static OwnerRouter CreateOwnerRouter(IServiceProvider sp) => new(
        sp.Require<INodeOwnershipResolver>(),
        null,
        sp.Require<RingAgreement>(),
        sp.Require<IGroupLeaderTable>(),
        (sp.Find<ElectionTimerOptions>() ?? new ElectionTimerOptions()).LeaderWaitTimeout,
        sp.Require<TimeProvider>(),
        sp.Require<IReplicaGroupLocator>())
    {
        ClusterDirectAuthority = sp.Find<IClusterDirectAuthority>(),
        Routes = sp.Find<OwnerRouteMetrics>(),
    };
}
