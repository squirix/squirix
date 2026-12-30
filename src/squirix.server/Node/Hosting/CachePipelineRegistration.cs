using System;
using System.Diagnostics.Metrics;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Endpoint;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

internal static class CachePipelineRegistration
{
    internal static NodeServices AddSquirixCachePipeline(
        this NodeServices services,
        bool persistenceEnabled = false,
        bool metricsEnabled = false,
        bool admitBeforeCommit = false,
        string? orderedReadCacheName = null)
    {
        _ = services.Own(static sp => new RequestCacheAdapter<StoredValue>(sp.Require<ICacheOwner<StoredValue>>()));

        AddOwnershipGuardLayer(services, persistenceEnabled, orderedReadCacheName);
        AddCacheDecoratorChain(services, metricsEnabled, admitBeforeCommit);
        _ = services.Own<IRequestCache<StoredValue>>(static sp => sp.Require<TracingCacheDecorator<StoredValue>>());
        _ = services.Own<IDistributedCacheAccess>(static sp => new NodeDistributedCacheAccess(
            ResolveLocalCache(sp),
            sp.Require<ICacheOwner<StoredValue>>(),
            sp.Find<JournalLoggingCacheDecorator<StoredValue>>(),
            sp.Require<IBackpressureGate>(),
            sp.Require<IBackpressureClientIdResolver>()));

        return services;
    }

    /// <summary>Creates the memory admission decorator over the owner-local cache.</summary>
    /// <param name="local">The owner-local cache; a <see cref="ReplicatedCache" /> on replication-activated hosts.</param>
    /// <param name="gate">The memory pressure gate.</param>
    /// <param name="estimator">The entry size estimator.</param>
    /// <param name="hasRecordedOutcome">The recorded-outcome lookup, or <see langword="null" /> on single-copy hosts.</param>
    /// <returns>The decorator; on replication-activated hosts it also refuses growing writes of a group while a member reports critical memory pressure.</returns>
    /// <remarks>
    /// Admission reads around a replicated write must never start an expiry commit: the write decides the expiry itself.
    /// An answer it gives without a log record comes from a fenced read, and never reports absent a key whose expired entry has no
    /// committed tombstone yet.
    /// </remarks>
    internal static MemoryAdmissionCacheDecorator<StoredValue> CreateAdmissionDecorator(
        IRequestCache<StoredValue> local,
        PressureGate gate,
        IAdmissionSizeEstimator<StoredValue> estimator,
        Func<string, string, string, bool>? hasRecordedOutcome)
    {
        var replicated = local as ReplicatedCache;
        return new MemoryAdmissionCacheDecorator<StoredValue>(
            local,
            gate,
            estimator,
            hasRecordedOutcome,
            replicated == null ? null : replicated.PeekEntryAsync,
            replicated == null ? null : replicated.PeekFencedEntryAsync,
            replicated == null ? null : replicated.HasMemberPressure);
    }

    /// <summary>Creates the lookup that asks the replica group owning a key whether it recorded an operation's outcome.</summary>
    /// <param name="registry">The groups this node serves.</param>
    /// <param name="owners">The ring owner of a key, which names its replica group.</param>
    /// <returns>The lookup by cache name, key and operation id; a group this node does not serve records nothing.</returns>
    /// <remarks>
    /// A key that passed the ownership guard belongs to a group this node leads. Without elections that is always the group this node
    /// owns, so the lookup asks the same group as before; with elections each led group answers for its own keys.
    /// </remarks>
    internal static Func<string, string, string, bool> RecordedOutcomeLookup(ReplicaGroupRegistry registry, INodeLocator owners)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(owners);
        return (cacheName, key, operationId) => registry.HasRecordedOutcome(owners.GetOwner(cacheName, key), cacheName, operationId);
    }

    /// <summary>
    /// Outermost decorator runs first: Tracing → DomainError → Validation → OwnershipGuard → Backpressure → Metrics → Memory.
    /// The ownership guard sits above admission and everything that commits, journals or takes key gates, so a remote key is refused before any of them.
    /// Validation stays outside Backpressure so invalid requests are rejected before taking an admission slot.
    /// </summary>
    /// <param name="services">Service collection receiving the decorator chain registrations.</param>
    /// <param name="metricsEnabled">Whether to wrap the cache with operation metrics.</param>
    /// <param name="admitBeforeCommit">Whether writes must be admitted before a durable commit.</param>
    private static void AddCacheDecoratorChain(NodeServices services, bool metricsEnabled, bool admitBeforeCommit)
    {
        if (admitBeforeCommit)
        {
            _ = services.Own(static sp => CreateAdmissionDecorator(
                ResolveLocalCache(sp),
                sp.Require<PressureGate>(),
                sp.Require<IAdmissionSizeEstimator<StoredValue>>(),
                HasRecordedOutcome(sp)));
        }

        if (metricsEnabled)
        {
            _ = services.Own(static sp => new CacheMetrics(sp.Require<Meter>()));
            _ = services.Own(static sp => new MetricsCacheDecorator<StoredValue>(AfterMemoryAdmission(sp), sp.Require<CacheMetrics>()));
        }

        _ = services.Own(static sp => new BackpressureCacheDecorator<StoredValue>(
            sp.Find<MetricsCacheDecorator<StoredValue>>() ?? AfterMemoryAdmission(sp),
            sp.Require<IBackpressureGate>(),
            sp.Require<IBackpressureClientIdResolver>()));
        _ = services.Own(static sp =>
        {
            // Only the table of the election state names elected leaders; the static table keeps the refusal trailers of static ownership.
            var leaders = sp.Require<IGroupLeaderTable>();
            return new OwnershipGuardCacheDecorator<StoredValue>(
                sp.Require<TopologyOptions>().NodeId,
                sp.Require<INodeLocator>(),
                leaders,
                leaders is not IDirectLeaderTable,
                sp.Require<BackpressureCacheDecorator<StoredValue>>(),
                sp.Find<IRoutedKeyContext>());
        });
        _ = services.Own(static sp => new ValidationCacheDecorator<StoredValue>(
            sp.Require<IGroupLeaderTable>() is IDirectLeaderTable { SoleOwner: not null }
                ? sp.Require<BackpressureCacheDecorator<StoredValue>>()
                : sp.Require<OwnershipGuardCacheDecorator<StoredValue>>(),
            EntryLimits.ValueBytes(sp.Require<FeatureState>().NetworkReplicationEnabled),
            sp.Find<IRoutedKeyContext>()));
        _ = services.Own(static sp => new DomainErrorMappingCacheDecorator<StoredValue>(sp.Require<ValidationCacheDecorator<StoredValue>>(), sp.Find<PressureGate>()));
        _ = services.Own(static sp => new TracingCacheDecorator<StoredValue>(sp.Require<DomainErrorMappingCacheDecorator<StoredValue>>(), sp.Require<TopologyOptions>().NodeId));
    }

    private static void AddOwnershipGuardLayer(NodeServices services, bool persistenceEnabled, string? orderedReadCacheName)
    {
        if (persistenceEnabled)
        {
            _ = services.Own(static sp =>
            {
                var journal = sp.Require<IJournalCoordinator>();
                return new DurableMutationExecutor(journal, sp.Require<IServerLoggerFactory>().CreateLogger<DurableMutationExecutor>(), UsesJournaledCapacity(sp))
                {
                    Wal = new WalMutationRoute(
                        journal.ReadyQueue ?? ThrowHelper.Throw<WalReadyQueue>(new InvalidOperationException("Durable mutations require an active WAL queue.")),
                        sp.Require<AcorinCacheAdapter<StoredValue>>().MutationGroupIndex),
                };
            });
            _ = services.Own(sp => new JournalLoggingCacheDecorator<StoredValue>(
                sp.Require<RequestCacheAdapter<StoredValue>>(),
                sp.Require<DurableMutationExecutor>(),
                sp.Require<TimeProvider>(),
                sp.Require<ICacheRawReader<StoredValue>>(),
                orderedReadCacheName,
                UsesJournaledCapacity(sp) ? sp.Require<ICacheOwner<StoredValue>>() : null)
            {
                CombineLocalWrites = !sp.Require<FeatureState>().NetworkReplicationEnabled,
                ReplacementAdmission = sp.Require<FeatureState>().NetworkReplicationEnabled ? null : sp.Find<ReplacementAdmission<StoredValue>>(),
            });
            _ = services.Own(static sp => new JournalPayloadPrepareCacheDecorator<StoredValue>(sp.Require<JournalLoggingCacheDecorator<StoredValue>>()));
            _ = services.Own(static sp => new OwnerCache(sp.Require<JournalPayloadPrepareCacheDecorator<StoredValue>>()));
            return;
        }

        _ = services.Own(static sp => new OwnerCache(sp.Require<RequestCacheAdapter<StoredValue>>()));
    }

    private static IRequestCache<StoredValue> AfterMemoryAdmission(IServiceProvider services) =>
        services.Find<MemoryAdmissionCacheDecorator<StoredValue>>() ?? ResolveLocalCache(services);

    /// <summary>Returns how memory admission asks whether the replica group of a key recorded an operation's outcome; none on single-copy hosts.</summary>
    /// <param name="sp">The service provider.</param>
    /// <returns>The lookup, or <see langword="null" /> when mutations do not commit through a replica group.</returns>
    private static Func<string, string, string, bool>? HasRecordedOutcome(IServiceProvider sp) => sp.Require<FeatureState>().NetworkReplicationEnabled
        ? RecordedOutcomeLookup(sp.Require<ReplicaGroupRegistry>(), sp.Require<INodeLocator>())
        : null;

    /// <summary>Resolves the owner-local cache: replicated commits on activated hosts, direct pipeline otherwise.</summary>
    /// <param name="sp">Service provider.</param>
    /// <returns>The local cache pipeline.</returns>
    private static IRequestCache<StoredValue> ResolveLocalCache(IServiceProvider sp)
    {
        var inner = sp.Require<OwnerCache>().Value;

        // FeatureState is the single source of truth: only network-replication-activated hosts commit.
        // RF=1 and foundation-only hosts keep the direct single-copy path untouched.
        if (!sp.Require<FeatureState>().NetworkReplicationEnabled)
            return inner;

        // Reads fence on the elected leader only under quorum reads, as the registry tells its elected leaders; a group led statically
        // has no read index to confirm.
        return new ReplicatedCache(inner, sp.Require<ReplicaGroupCommitters>(), sp.Require<ReplicaGroupRegistry>().QuorumReads);
    }

    private static bool UsesJournaledCapacity(IServiceProvider services) =>
        !services.Require<FeatureState>().NetworkReplicationEnabled && services.Require<ICacheOwner<StoredValue>>().HasCapacity;
}
