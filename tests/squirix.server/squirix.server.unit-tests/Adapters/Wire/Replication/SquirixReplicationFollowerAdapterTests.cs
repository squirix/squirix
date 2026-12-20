using System;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Adapters.Wire.Replication.SquirixReplicationAdapterTestHelpers;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Unit tests for the follower paths of <see cref="SquirixReplicationServiceAdapter" />.</summary>
[Immutable]
public sealed class SquirixReplicationFollowerAdapterTests : ServerUnitTestBase
{
    /// <summary>Verifies that an empty append batch succeeds as a heartbeat.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EmptyAppendOnServedGroupSucceedsAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", cancellationToken);
        var request = new AppendReplicaEntriesRequest { Header = follower.Header, PrevLogIndex = 0, PrevLogTerm = 0, LeaderCommitIndex = 0 };

        var response = await follower.Adapter.AppendReplicaEntriesAsync(request, follower.Context);

        _ = await Assert.That(response.Success).IsTrue();
        _ = await Assert.That(response.Term).IsEqualTo(7UL);
        _ = await Assert.That(response.LastLogIndex).IsEqualTo(0UL);
        _ = await Assert.That(response.RefusalCode).IsEqualTo(string.Empty);
    }

    /// <summary>Verifies that an append reply carries whether the node is at critical memory pressure right now.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendReplyCarriesMemoryPressureAsync(CancellationToken cancellationToken)
    {
        var pressure = new SwitchableMemoryPressure();
        await using var follower = await CreateFollowerScopeAsync("node-a", false, null, pressure, cancellationToken);
        var request = new AppendReplicaEntriesRequest { Header = follower.Header, PrevLogIndex = 0, PrevLogTerm = 0, LeaderCommitIndex = 0 };

        var calm = await follower.Adapter.AppendReplicaEntriesAsync(request, follower.Context);
        pressure.Set(true);
        var critical = await follower.Adapter.AppendReplicaEntriesAsync(request, follower.Context);

        _ = await Assert.That((calm.Success, calm.MemoryPressure)).IsEqualTo((true, false));
        _ = await Assert.That((critical.Success, critical.MemoryPressure)).IsEqualTo((true, true));
    }

    /// <summary>A follower with memory accounting disabled accepts an append without setting the pressure flag.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UntrackedFollowerOmitsPressureFlag(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", cancellationToken);
        var request = new AppendReplicaEntriesRequest { Header = follower.Header, PrevLogIndex = 0, PrevLogTerm = 0, LeaderCommitIndex = 0 };

        var reply = await follower.Adapter.AppendReplicaEntriesAsync(request, follower.Context);

        _ = await Assert.That((reply.Success, reply.MemoryPressure)).IsEqualTo((true, false));
    }

    /// <summary>Verifies that GetReplicaStatus reports a ready follower.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task GetStatusOnServedGroupReturnsReadyAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", cancellationToken);
        var request = new GetReplicaStatusRequest { Header = follower.Header };

        var response = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);

        _ = await Assert.That(response.Readiness).IsEqualTo("ready");
        _ = await Assert.That(response.MemberState).IsEqualTo("complete");
        _ = await Assert.That(response.LastLogIndex).IsEqualTo(0UL);
        _ = await Assert.That(response.CommitIndex).IsEqualTo(0UL);
        _ = await Assert.That(response.RefusalCode).IsEqualTo(string.Empty);
    }

    /// <summary>The status wire fingerprint has identical bytes and independent storage from the durable status.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StatusFingerprintOwnsWireBytes(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", cancellationToken);
        var current = await GroupStatusAsync(follower, cancellationToken);
        var request = new GetReplicaStatusRequest { Header = follower.Header };

        var response = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);

        _ = await Assert.That(current.TopologyFingerprint.IsEmpty).IsFalse();
        await SequenceAssert.EqualAsync(current.TopologyFingerprint.ToArray(), response.TopologyFingerprint.ToArray());
        _ = await Assert.That(current.TopologyFingerprint.Equals(response.TopologyFingerprint)).IsFalse();
        _ = await Assert.That(response.ConfigurationGeneration).IsEqualTo(current.ConfigurationGeneration);
    }

    /// <summary>Verifies that votes for the group this node statically leads are refused with failover on and leave its metadata unchanged.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OwnGroupVoteIsRefusedAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync(CreateTopology().NodeId, true, null, cancellationToken);
        follower.Header.Term = 2;
        var request = new ReplicaVoteRequest { Header = follower.Header };
        var before = await GroupMetadataFile.ReadBytesAsync(MetaPath(follower), cancellationToken);

        var vote = await follower.Adapter.RequestVoteAsync(request, follower.Context);
        var preVote = await follower.Adapter.PreVoteAsync(request, follower.Context);

        _ = await Assert.That(vote.Granted).IsFalse();
        _ = await Assert.That(vote.RefusalCode).IsEqualTo(RefusalCodes.NotReady);
        _ = await Assert.That(vote.Term).IsEqualTo(0UL);
        _ = await Assert.That(preVote.Granted).IsFalse();
        _ = await Assert.That(preVote.RefusalCode).IsEqualTo(RefusalCodes.NotReady);
        _ = await Assert.That(preVote.Term).IsEqualTo(0UL);
        var after = await GroupMetadataFile.ReadBytesAsync(MetaPath(follower), cancellationToken);
        await SequenceAssert.EqualAsync(before, after);
    }

    /// <summary>Verifies that once an election driver runs for the own group, a vote for it reaches the log like any other group.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DrivenOwnGroupVoteReachesLogAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync(CreateTopology().NodeId, true, null, cancellationToken);
        follower.Registry.StateFor(follower.Header.GroupId).SetElectionDriven(true);
        follower.Header.Term = 2;

        var vote = await follower.Adapter.RequestVoteAsync(new ReplicaVoteRequest { Header = follower.Header }, follower.Context);

        _ = await Assert.That((vote.Granted, vote.Term)).IsEqualTo((true, 2UL));
        var status = await GroupStatusAsync(follower, cancellationToken);
        _ = await Assert.That((status.CurrentTerm, status.VotedFor)).IsEqualTo((2UL, "node-a"));
    }

    /// <summary>Verifies that the replica status reports the election role: a leader only once it has authority.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StatusReportsElectionRoleAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", true, null, cancellationToken);
        var state = follower.Registry.StateFor(follower.Header.GroupId);
        var request = new GetReplicaStatusRequest { Header = follower.Header };
        var before = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        var promoting = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);
        _ = state.GrantAuthority(2UL);
        var staleTerm = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);
        _ = await Assert.That(follower.Registry.TryGetLog(follower.Header.GroupId, out var log)).IsTrue();
        _ = await log!.ObserveTermAsync(2UL, cancellationToken);

        var leading = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);

        _ = await Assert.That((before.Role, promoting.Role, staleTerm.Role, leading.Role)).IsEqualTo(("follower", "candidate", "candidate", "leader"));
        _ = await Assert.That(leading.Term).IsEqualTo(2UL);
    }

    /// <summary>Verifies that a pre-vote on a served group answers from the log and leaves the term unchanged.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PreVoteOnServedGroupKeepsTermAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", true, null, cancellationToken);
        var request = new ReplicaVoteRequest { Header = follower.Header };

        var response = await follower.Adapter.PreVoteAsync(request, follower.Context);

        _ = await Assert.That(response.Granted).IsTrue();
        _ = await Assert.That(response.Term).IsEqualTo(0UL);
        var status = await GroupStatusAsync(follower, cancellationToken);
        _ = await Assert.That(status.CurrentTerm).IsEqualTo(0UL);
        _ = await Assert.That(status.VotedFor).IsEqualTo(string.Empty);
    }

    /// <summary>Verifies that a vote for the static provisional leader term is refused without changing the log.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ProvisionalTermVoteIsRefusedAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", true, null, cancellationToken);
        follower.Header.Term = 1;
        var request = new ReplicaVoteRequest { Header = follower.Header };

        var response = await follower.Adapter.RequestVoteAsync(request, follower.Context);

        _ = await Assert.That(response.Granted).IsFalse();
        _ = await Assert.That(response.RefusalCode).IsEqualTo(RefusalCodes.StaleTerm);
        _ = await Assert.That(response.Term).IsEqualTo(0UL);
        var status = await GroupStatusAsync(follower, cancellationToken);
        _ = await Assert.That(status.CurrentTerm).IsEqualTo(0UL);
        _ = await Assert.That(status.VotedFor).IsEqualTo(string.Empty);
    }

    /// <summary>Verifies that GetReplicaStatus reports the term of the last log entry and the applied index.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StatusReportsLogTermAndAppliedAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", cancellationToken);
        var log = GroupLog(follower);
        FollowerLogEntry[] entries = [new(1UL, 7UL, new byte[] { 1 }), new(2UL, 7UL, new byte[] { 2 })];
        _ = await log.AppendAsync(new FollowerLogAppendRequest("node-a", 7UL, 0UL, 0UL, 2UL, entries), cancellationToken);
        await FollowerLogTestKit.MakeCommitDurableAsync(log, cancellationToken);
        _ = await log.AdvanceAppliedAsync(1UL, cancellationToken);
        var request = new GetReplicaStatusRequest { Header = follower.Header };

        var response = await follower.Adapter.GetReplicaStatusAsync(request, follower.Context);

        _ = await Assert.That(response.LastLogIndex).IsEqualTo(2UL);
        _ = await Assert.That(response.LastLogTerm).IsEqualTo(7UL);
        _ = await Assert.That(response.CommitIndex).IsEqualTo(2UL);
        _ = await Assert.That(response.AppliedIndex).IsEqualTo(1UL);
    }

    /// <summary>A verified sender outside the replica set of the group gets no vote and no pre-vote, and no term reaches the log.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NonMemberVoteIsRefusedAsync(CancellationToken cancellationToken)
    {
        var members = new ReplicaMembership(new ReplicaGroupLocator(new ReplicaAssignments(["node-b", "node-c", "node-d"]), 3), ["node-b"]);
        await using var follower = await CreateFollowerScopeAsync("node-b", true, members, cancellationToken);
        follower.Header.Term = 2;
        var request = new ReplicaVoteRequest { Header = follower.Header };

        var vote = await follower.Adapter.RequestVoteAsync(request, follower.Context);
        var preVote = await follower.Adapter.PreVoteAsync(request, follower.Context);

        _ = await Assert.That((vote.Granted, vote.RefusalCode, vote.Term)).IsEqualTo((false, RefusalCodes.NotMember, 0UL));
        _ = await Assert.That((preVote.Granted, preVote.RefusalCode, preVote.Term)).IsEqualTo((false, RefusalCodes.NotMember, 0UL));
        var status = await GroupStatusAsync(follower, cancellationToken);
        _ = await Assert.That((status.CurrentTerm, status.VotedFor)).IsEqualTo((0UL, string.Empty));
    }

    /// <summary>Verifies that a vote on a served group is granted to the verified sender and persisted before the answer.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VoteOnServedGroupIsGrantedAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", true, null, cancellationToken);
        follower.Header.Term = 2;
        var request = new ReplicaVoteRequest { Header = follower.Header };

        var response = await follower.Adapter.RequestVoteAsync(request, follower.Context);

        _ = await Assert.That(response.Granted).IsTrue();
        _ = await Assert.That(response.Term).IsEqualTo(2UL);
        _ = await Assert.That(response.RefusalCode).IsEqualTo(string.Empty);
        var status = await GroupStatusAsync(follower, cancellationToken);
        _ = await Assert.That(status.CurrentTerm).IsEqualTo(2UL);
        _ = await Assert.That(status.VotedFor).IsEqualTo("node-a");
    }

    /// <summary>Verifies that while automatic failover is off a vote on a served group is refused and changes no durable term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VoteWithFailoverOffChangesNoTermAsync(CancellationToken cancellationToken)
    {
        await using var follower = await CreateFollowerScopeAsync("node-a", cancellationToken);
        var request = new ReplicaVoteRequest { Header = follower.Header };
        var before = await GroupMetadataFile.ReadBytesAsync(MetaPath(follower), cancellationToken);

        var vote = await follower.Adapter.RequestVoteAsync(request, follower.Context);
        var preVote = await follower.Adapter.PreVoteAsync(request, follower.Context);

        _ = await Assert.That(vote.Granted).IsFalse();
        _ = await Assert.That(vote.RefusalCode).IsEqualTo(RefusalCodes.NotReady);
        _ = await Assert.That(vote.Term).IsEqualTo(0UL);
        _ = await Assert.That(preVote.Granted).IsFalse();
        _ = await Assert.That(preVote.RefusalCode).IsEqualTo(RefusalCodes.NotReady);
        var status = await GroupStatusAsync(follower, cancellationToken);
        _ = await Assert.That(status.CurrentTerm).IsEqualTo(0UL);
        _ = await Assert.That(status.VotedFor).IsEqualTo(string.Empty);
        var after = await GroupMetadataFile.ReadBytesAsync(MetaPath(follower), cancellationToken);
        await SequenceAssert.EqualAsync(before, after);
    }

    /// <summary>Gets the log of the group served by the scope.</summary>
    /// <param name="follower">The follower scope.</param>
    /// <returns>The group log.</returns>
    /// <exception cref="InvalidOperationException">The registry serves no log for the scope group.</exception>
    internal static IFollowerLog GroupLog(FollowerScope follower) =>
        follower.Registry.TryGetLog(follower.Header.GroupId, out var log) ? log : throw new InvalidOperationException("The scope serves no group log.");

    /// <summary>Reads the durable status of the group served by the scope.</summary>
    /// <param name="follower">The follower scope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The group log status.</returns>
    internal static ValueTask<FollowerLogStatus> GroupStatusAsync(FollowerScope follower, CancellationToken cancellationToken) =>
        GroupLog(follower).GetStatusAsync(cancellationToken);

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
    /// <param name="dynamic">Whether the group belongs to a dynamic cluster.</param>
    /// <param name="voluntary">Current authorization of a voluntary leadership transfer.</param>
    /// <returns>The follower scope owning the adapter and its storage.</returns>
    internal static async Task<FollowerScope> CreateFollowerScopeAsync(
        string groupId,
        bool votesEnabled,
        IReplicaMembership? members,
        ICriticalMemoryPressureReader? memoryPressure,
        CancellationToken cancellationToken,
        bool transferEnabled = false,
        bool dynamic = false,
        RangeVoluntaryTransfer.Authorize? voluntary = null)
    {
        var topology = CreateTopology(votesEnabled);
        var mtls = new MtlsOptions { InternalListenPort = 6001 };
        var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        var peerCertificate = MtlsTestCertificateFactory.CreatePeerCertificate(bundle.Ca, "node-a");
        var material = MtlsCertificate.Create(peerCertificate, bundle.Ca);
        var dir = new TempDirectory("squirix-replication-adapter");
        await SeededLogs.SeedGroupsAsync(dir, [groupId], cancellationToken);
        var fingerprint = transferEnabled || dynamic ? [.. TopologyFingerprint.CreateFromTopology(topology, mtls).Bytes] : Encoding.UTF8.GetBytes("\t");
        var registry = new ReplicaGroupRegistry(dir, [groupId], transferEnabled || dynamic ? 3 : 1, fingerprint, topology.ConfigurationGeneration, NullLoggerFactory.Instance, new FollowerLogOptions { LocalNodeId = topology.NodeId, TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = TimeProvider.System,
            ExplicitMetadataGenesis = dynamic,
        };
        await registry.OpenAsync(cancellationToken);
        var adapter = new SquirixReplicationServiceAdapter(topology, mtls, ReplicationPeers.Create(topology, material, TimeProvider.System), registry, members ?? TestDoubles.CreateReplicaMembers(), null, memoryPressure)
        {
            TransferEnabled = transferEnabled,
            VoluntaryTransfer = voluntary,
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
    private static Task<FollowerScope> CreateFollowerScopeAsync(string groupId, bool votesEnabled, IReplicaMembership? members, CancellationToken cancellationToken) =>
        CreateFollowerScopeAsync(groupId, votesEnabled, members, null, cancellationToken);

    /// <summary>Gets the metadata file path of the group served by the scope.</summary>
    /// <param name="follower">The follower scope.</param>
    /// <returns>The group metadata file path.</returns>
    private static string MetaPath(FollowerScope follower) => GroupStoragePaths.GetMetadataPath(follower.Dir, follower.Header.GroupId);

    [Immutable]
    internal sealed class FollowerScope : IAsyncDisposable
    {
        internal required SquirixReplicationServiceAdapter Adapter { get; init; }

        internal required MtlsTestCertificateBundle Bundle { get; init; }

        internal required TempDirectory Dir { get; init; }

        internal required EnvelopeHeader Header { get; init; }

        internal required PeerCallContext Context { get; init; }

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
