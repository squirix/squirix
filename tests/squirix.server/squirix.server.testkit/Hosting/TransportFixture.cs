using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Replication;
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
            await ConfigureBuilderCoreAsync(node, cluster, args, token).ConfigureAwait(false);
            Register(node, cluster, args);
        }

        TestNodeServices.Install(node, services);
    }

    internal static async Task OpenStorageAsync(IServiceProvider services, CancellationToken token)
    {
        if (services.Find<CatalogHostState>() != null || services.Find<PersistenceOptions>() is not { } persistence ||
            services.Find<ReplicaGroupActivation>() == null)
        {
            await ServerHostingComposition.OpenStorageAsync(services, token).ConfigureAwait(false);
            return;
        }

        _ = services.Require<DataDirectoryLock>();
        await ValidateStandaloneStorageAsync(persistence, token).ConfigureAwait(false);
        if (!Directory.Exists(GroupStoragePaths.GetRoot(persistence.DataDir)) && LegacyVolume.HasDurableCacheJournalState(persistence.DataDir))
            throw new InvalidOperationException("Cannot adopt standalone journal data into replica storage. Use a fresh volume.");

        await OpenAuthorizedStorageAsync(services, services.Require<ReplicaGroupRegistry>(), null, token).ConfigureAwait(false);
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
            QuorumReads = cluster is { QuorumReadsEnabled: true, AutomaticFailoverEnabled: true },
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
}
