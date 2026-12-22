using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.TestKit.Replication;
using static Squirix.Server.Node.Hosting.ServerHostingComposition;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Isolated transport and WAL fixtures with a prescribed set of endpoints. Never installed on catalog hosts.</summary>
internal static class TransportFixture
{
    internal static async Task ConfigureBuilderAsync(TestServiceCollection services, TopologyOptions cluster, Action<CompositionArgs> configure, CancellationToken token)
    {
        var node = new NodeServices();
        var args = new CompositionArgs();
        configure(args);
        if (args.DynamicGenesis != null || args.DynamicJoin != null || args.DynamicJoinReceipt != null)
        {
            await ServerHostingComposition.ConfigureBuilderAsync(node, cluster, args, token).ConfigureAwait(false);
        }
        else
        {
            await ServerHostingComposition.ConfigureBuilderCoreAsync(node, cluster, args, token).ConfigureAwait(false);
            TransportFixture.Register(node, cluster, args);
        }

        TestNodeServices.Install(node, services);
    }

    internal static void Register(NodeServices services, TopologyOptions cluster, CompositionArgs args)
    {
        var ids = new string[cluster.Peers.Count];
        for (var i = 0; i < ids.Length; i++)
            ids[i] = cluster.Peers[i].NodeId;

        var placement = new ReplicaGroupLocator(new ReplicaAssignments(ids), cluster.ReplicaCount);
        _ = services.ReplaceFactory<IReplicaGroupLocator>(_ => placement);
        _ = services.ReplaceFactory<INodeLocator>(_ => new FixtureRangeLocator(ids));
        var valueLimit = EntryLimits.ValueBytes(FeatureState.Resolve(cluster, args.FoundationOnly).NetworkReplicationEnabled);
        _ = services.ReplaceFactory<RingFingerprint>(_ => RingFingerprint.Create(cluster.ClusterId, ids, valueLimit));
        _ = services.ReplaceFactory<IGroupLeaderTable>(_ => new StaticLeaderTable(cluster.NodeId, ids.Length == 1));
        if (cluster.ReplicaCount <= 1 || args.FoundationOnly)
            return;

        _ = services.Own(sp => new ReplicaGroupActivation([.. TopologyFingerprint.CreateFromTopology(cluster, sp.Require<MtlsOptions>()).Bytes]));
        _ = services.Own(sp => new ReplicaGroupRegistry(
            sp.Require<PersistenceOptions>().DataDir,
            ReplicaGroupMembership.GroupsServedBy(placement, ids, cluster.NodeId),
            cluster.ReplicaCount,
            sp.Require<ReplicaGroupActivation>().FingerprintBytes.AsMemory(),
            cluster.ConfigurationGeneration,
            sp.Require<IServerLoggerFactory>(),
            ReplicaGroups.ReplicaGroupLogOptions(sp, cluster.NodeId))
        {
            Election = sp.Find<ElectionTimerOptions>() ?? new ElectionTimerOptions(),
            ElectionClock = sp.Require<TimeProvider>(),
            QuorumReads = cluster.QuorumReadsEnabled && cluster.AutomaticFailoverEnabled,
        });
        _ = services.Own<IReplicaMembership>(sp => new ReplicaMembership(placement, sp.Require<ReplicaGroupRegistry>().GroupIds));
        if (cluster.AutomaticFailoverEnabled)
        {
            ReplicaGroups.RegisterLeaders(services);
        }
        else
        {
            _ = services.Own(sp =>
            {
                var fingerprint = sp.Require<ReplicaGroupActivation>().FingerprintBytes;
                var committer = ReplicaGroups.CreateCommitter(sp, fingerprint, cluster.NodeId, null);
                return new ReplicaGroupCommitters([committer], cluster.NodeId, sp.Require<INodeLocator>(), sp.Require<TimeProvider>());
            });
        }

        ReplicaGroupBootstrapRegistration.Add(services);
        ReplicaGroups.RegisterWorkers(services);
        ReplicaGroups.AddDataGroupMaintenance(services, args.ExpirationSweepInterval);
        if (cluster.AutomaticFailoverEnabled)
            ReplicaGroups.AddReplicaElection(services);
    }

    internal static async Task OpenStorageAsync(IServiceProvider services, CancellationToken token)
    {
        if (services.Find<CatalogHostState>() != null || services.Find<PersistenceOptions>() is not { } persistence ||
            services.Find<ReplicaGroupActivation>() is not { } activation)
        {
            await ServerHostingComposition.OpenStorageAsync(services, token).ConfigureAwait(false);
            return;
        }

        _ = services.Require<DataDirectoryLock>();
        await ValidateStandaloneStorageAsync(persistence, token).ConfigureAwait(false);
        var cluster = services.Require<TopologyOptions>();
        await EnsureActivatedTopologyAsync(persistence.DataDir, activation.FingerprintBytes.AsMemory(), cluster.ConfigurationGeneration, cluster.ReplicaCount, token).ConfigureAwait(false);
        await OpenAuthorizedStorageAsync(services, services.Require<ReplicaGroupRegistry>(), null, token).ConfigureAwait(false);
    }

    private static async Task EnsureActivatedTopologyAsync(
        string dataDir,
        ReadOnlyMemory<byte> fingerprint,
        ulong generation,
        int replicaCount,
        CancellationToken cancellationToken)
    {
        var store = new ActivatedTopologyStampStore(dataDir);
        var current = new ActivatedTopologyStamp { Generation = generation, Fingerprint = fingerprint, ReplicaCount = replicaCount };
        var stamped = await store.ReadAsync(cancellationToken).ConfigureAwait(false);
        if (stamped == null)
        {
            // A truly empty data directory is a first activation: record the configured identity and proceed.
            // Only RF>1 activation writes the stamp, so a directory that already carries durable cache journal
            // state belonged to an RF=1 node. Stamping it as RF>1 would adopt data no replica group holds, and
            // moving RF=1 data to RF>1 is not supported, so refuse startup.
            if (replicaCount > 1 && ActivatedTopologyStampStore.HasDurableCacheJournalState(dataDir))
            {
                throw new InvalidOperationException(
                    "Data directory holds durable cache journal state but no activated topology stamp, so it was last used by an RF=1 node; " +
                    "moving existing RF=1 data to RF>1 is not supported in this release. " +
                    "Start the RF>1 node on an empty data directory, or migrate the data at the application level.");
            }

            await store.PublishAsync(current, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (!stamped.Matches(current))
        {
            throw new InvalidOperationException(
                $"Configured topology does not match the activated topology stamp in the data directory: {stamped.DescribeChange(current)}. " +
                "Changing the activated topology of an existing data directory is not supported in this release; " +
                "start the node with the configuration and package version the directory was activated with, or on an empty data directory.");
        }
    }
}
