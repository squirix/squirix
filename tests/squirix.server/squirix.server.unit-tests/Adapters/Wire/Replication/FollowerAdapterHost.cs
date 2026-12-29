using System;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using static Squirix.Server.UnitTests.Adapters.Wire.Replication.SquirixReplicationAdapterTestHelpers;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

internal static class FollowerAdapterHost
{
    /// <summary>Creates an adapter backed by an opened single-group registry, with automatic failover off.</summary>
    /// <param name="groupId">The replica group identifier served by the registry.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The follower scope owning the adapter and its storage.</returns>
    internal static Task<FollowerScope> CreateFollowerScopeAsync(string groupId, CancellationToken cancellationToken) =>
        CreateFollowerScopeAsync(groupId, false, null, null, cancellationToken);

    /// <summary>Creates an adapter backed by an opened single-group registry.</summary>
    /// <param name="groupId">The replica group identifier served by the registry.</param>
    /// <param name="votesEnabled">Whether automatic failover is on, so the adapter answers votes from the log.</param>
    /// <param name="members">The replica sets of the group; <see langword="null" /> counts every node a member.</param>
    /// <param name="memoryPressure">The reader of the critical memory pressure the replies report; <see langword="null" /> reports none.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="transferEnabled">Whether to use the transfer protocol with the configured topology digest.</param>
    /// <param name="cluster">Dynamic cluster membership and voluntary transfer authorization.</param>
    /// <returns>The follower scope owning the adapter and its storage.</returns>
    internal static async Task<FollowerScope> CreateFollowerScopeAsync(
        string groupId,
        bool votesEnabled,
        IReplicaMembership? members,
        ICriticalMemoryPressureReader? memoryPressure,
        CancellationToken cancellationToken,
        bool transferEnabled = false,
        (bool Dynamic, RangeVoluntaryTransfer.Authorize? Voluntary) cluster = default)
    {
        var topology = CreateTopology(votesEnabled);
        var mtls = new MtlsOptions { InternalListenPort = 6001 };
        var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        var peerCertificate = MtlsTestCertificateFactory.CreatePeerCertificate(bundle.Ca, "node-a");
        var material = MtlsCertificate.Create(peerCertificate, bundle.Ca);
        var dir = new TempDirectory("squirix-replication-adapter");
        await SeededLogs.SeedGroupsAsync(dir, [groupId], cancellationToken);
        var fingerprint = transferEnabled || cluster.Dynamic ? [.. TopologyFingerprint.CreateFromTopology(topology, mtls).Bytes] : Encoding.UTF8.GetBytes("\t");
        var registry = new ReplicaGroupRegistry(dir, [groupId], transferEnabled || cluster.Dynamic ? 3 : 1, fingerprint, topology.ConfigurationGeneration, NullLoggerFactory.Instance, new FollowerLogOptions { LocalNodeId = topology.NodeId, TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = TimeProvider.System,
            ExplicitMetadataGenesis = cluster.Dynamic,
        };
        await registry.OpenAsync(cancellationToken);
        var adapter = new SquirixReplicationServiceAdapter(topology, mtls, ReplicationPeers.Create(topology, material, TimeProvider.System), registry, members ?? TestDoubles.CreateReplicaMembers(), null, memoryPressure)
        {
            TransferEnabled = transferEnabled,
            VoluntaryTransfer = cluster.Voluntary,
        };
        var header = new EnvelopeHeader
        {
            SchemaVersion = EnvelopeSchema.Version,
            SenderNodeId = "node-a",
            LeaderNodeId = "node-a",
            GroupId = groupId,
            Term = 7,
            TopologyFingerprint = fingerprint,
            ConfigurationGeneration = topology.ConfigurationGeneration,
        };
        var httpContext = new PeerCallContext
        {
            LocalPort = mtls.InternalListenPort,
            ClientCertificate = peerCertificate,
            InternalListener = true,
        };
        return new FollowerScope
        {
            Adapter = adapter,
            Bundle = bundle,
            Dir = dir,
            Header = header,
            Context = httpContext,
            Material = material,
            PeerCertificate = peerCertificate,
            Registry = registry,
        };
    }

    /// <summary>Creates an adapter backed by an opened single-group registry that reports no memory pressure.</summary>
    /// <param name="groupId">The replica group identifier served by the registry.</param>
    /// <param name="votesEnabled">Whether automatic failover is on, so the adapter answers votes from the log.</param>
    /// <param name="members">The replica sets of the group; <see langword="null" /> counts every node a member.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The follower scope owning the adapter and its storage.</returns>
    internal static Task<FollowerScope> CreateFollowerScopeAsync(string groupId, bool votesEnabled, IReplicaMembership? members, CancellationToken cancellationToken) =>
        CreateFollowerScopeAsync(groupId, votesEnabled, members, null, cancellationToken);

    /// <summary>Gets the log of the group served by the scope.</summary>
    /// <param name="follower">The follower scope.</param>
    /// <returns>The group log.</returns>
    /// <exception cref="InvalidOperationException">The registry serves no log for the scope group.</exception>
    internal static IFollowerLog GroupLog(FollowerScope follower) => follower.Registry.TryGetLog(follower.Header.GroupId, out var log)
        ? log
        : throw new InvalidOperationException("The scope serves no group log.");

    /// <summary>Reads the durable status of the group served by the scope.</summary>
    /// <param name="follower">The follower scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The group log status.</returns>
    internal static ValueTask<FollowerLogStatus> GroupStatusAsync(FollowerScope follower, CancellationToken cancellationToken) =>
        GroupLog(follower).GetStatusAsync(cancellationToken);

    [Immutable]
    internal sealed class FollowerScope : IAsyncDisposable
    {
        internal required SquirixReplicationServiceAdapter Adapter { get; init; }

        internal required MtlsTestCertificateBundle Bundle { get; init; }

        internal required PeerCallContext Context { get; init; }

        internal required TempDirectory Dir { get; init; }

        internal required EnvelopeHeader Header { get; init; }

        internal required IDisposable Material { get; init; }

        internal required X509Certificate2 PeerCertificate { get; init; }

        internal required ReplicaGroupRegistry Registry { get; init; }

        public async ValueTask DisposeAsync()
        {
            await Registry.DisposeAsync().ConfigureAwait(false);
            Dir.Dispose();
            Material.Dispose();
            PeerCertificate.Dispose();
            Bundle.Dispose();
        }
    }
}
