using System;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Node.Hosting;

/// <summary>Registers the receiver of the state transfer of a replica group, the port through which it reaches the cache of the node, and the sender of the leader.</summary>
internal static class ReplicaTransferRegistration
{
    /// <summary>Registers the state sink and the transfer receiver.</summary>
    /// <param name="services">Node component registrations.</param>
    /// <remarks>The container owns the receiver and disposes its idle timers on host shutdown.</remarks>
    internal static void Add(NodeServices services)
    {
        _ = services.Own<IReplicaStateSink>(static sp => new ReplicaStateSink(
            sp.Require<ReplicaGroupAppliers>(),
            sp.Require<ReplicaGroupCommitters>(),
            sp.Require<OwnerCache>().Value,
            Entries(sp),
            sp.Require<IJournalCoordinator>(),
            sp.Require<ISnapshotReadinessStatus>()));
        _ = services.Own(static sp => new ReplicaTransferReceiver(
            sp.Require<ReplicaGroupRegistry>(),
            sp.Require<IReplicaMembership>(),
            sp.Require<IReplicaStateSink>(),
            sp.Find<ReplicaTransferOptions>() ?? new ReplicaTransferOptions(),
            sp.Require<TimeProvider>(),
            sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaTransferReceiver>(),
            sp.Require<TopologyOptions>().NodeId));
        _ = services.Own(static sp => new ReplicaStateTransfers(
            sp.Require<IReplicaTransferGateway>(),
            Entries(sp),
            sp.Require<IJournalCoordinator>(),
            sp.Find<ReplicaTransferOptions>() ?? new ReplicaTransferOptions(),
            sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaStateTransfers>(),
            sp.Require<ReplicaCatchUpMetrics>())
        {
            ChecksumRetryOptions = sp.Find<ReplicaReadinessOptions>() ?? new ReplicaReadinessOptions(),
            TermCeiling = new ReplicaTermCeiling(sp.Require<IReplicaBootstrapGateway>(), ReplicaVerificationProbe.ProbeTimeout),
        });
        return;

        static ReplicaGroupEntries Entries(IServiceProvider sp)
        {
            var reader = sp.Require<ICacheSnapshotReader<StoredValue>>();
            var locator = sp.Require<INodeLocator>();
            return sp.Require<ReplicaGroupRegistry>().EntryPolicy.RangeCluster is not null
                ? new ReplicaGroupEntries(reader, locator, sp.Require<NodeCache<SlotValue>>().RangeKeys(), sp.Require<ICacheRawReader<StoredValue>>())
                : new ReplicaGroupEntries(reader, locator);
        }
    }
}
