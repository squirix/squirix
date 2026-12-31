using System;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Networking;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Node.Hosting;

internal static class FrameworkServiceRegistration
{
    internal static NodeServices AddSquirixFrameworkServices(this NodeServices services)
    {
        _ = services.Own(static sp => new CacheRequestAdmission(sp.Require<IBackpressureGate>(), sp.Require<IBackpressureClientIdResolver>()));
        _ = services.Own(static sp => new CacheRequestDispatcher(
            sp.Require<RoutedCacheOperations<StoredValue>>(),
            sp.Require<CacheRequestAdmission>(),
            sp.Require<ServerCallCorrelation>(),
            sp.Find<BinaryCallObserver>(),
            sp.Find<IClusterTopologyDiscovery>(),
            sp.Find<IClusterKeyScan>(),
            sp.Find<IAtomicSlotRemove>())
        {
            Demand = sp.Find<IRangeDemandMeter>(),
            Writes = !sp.Require<FeatureState>().NetworkReplicationEnabled && sp.Find<IJournalCoordinator>() != null && sp.Find<AcorinCacheAdapter<StoredValue>>() is { } cache
                ? new MutationScheduler<SessionWrite, bool>(cache.MutationGroupCount, 256, Frames.MaxExtendedBodyBytes, cache.MutationGroupIndex, SessionWrite.Take, sp.Require<TimeProvider>())
                : null,
        });

        _ = services.Own(static sp => new CacheCommands(
            sp.Require<CacheRequestDispatcher>(),
            sp.Find<NativeConnectionAuthenticationValidator>(),
            sp.Require<TimeProvider>(),
            sp.Require<FeatureState>().NetworkReplicationEnabled,
            sp.Require<IServerLoggerFactory>().CreateLogger(TcpListenerHost.LogCategory),
            sp.Find<IRespRangeAuthority>(),
            sp.Find<OwnerRouteMetrics>()));

        _ = services.Own(static sp => new ReadinessMonitor(sp.All<ReadinessCheck>(), sp, sp.Require<IServerLoggerFactory>().CreateLogger<ReadinessMonitor>()));

        // One verifier is shared by every inbound consumer so an expiry on an open connection is logged once; it resolves to null (GetService) when mTLS is disabled.
        _ = services.Own(static sp =>
        {
            var catalog = sp.Find<CatalogHostState>();
            return VerifiedPeerCertificates.CreateIfEnabled(
                sp.Require<TopologyOptions>(),
                sp.Require<MtlsCertificate>(),
                TimeProvider.System,
                sp.Require<IServerLoggerFactory>().CreateLogger<VerifiedPeerCertificates>(),
                catalog == null ? null : catalog.AuthorizesPeer)!;
        });

        return services;
    }
}
