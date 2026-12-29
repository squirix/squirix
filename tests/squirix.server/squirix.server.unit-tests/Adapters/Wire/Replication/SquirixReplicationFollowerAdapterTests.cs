using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Adapters.Wire.Replication.FollowerAdapterHost;
using static Squirix.Server.UnitTests.Adapters.Wire.Replication.SquirixReplicationAdapterTestHelpers;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Unit tests for the follower paths of <see cref="SquirixReplicationServiceAdapter" />.</summary>
[Immutable]
public sealed class SquirixReplicationFollowerAdapterTests : ServerUnitTestBase
{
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

    /// <summary>Gets the metadata file path of the group served by the scope.</summary>
    /// <param name="follower">The follower scope.</param>
    /// <returns>The group metadata file path.</returns>
    private static string MetaPath(FollowerScope follower) => GroupStoragePaths.GetMetadataPath(follower.Dir, follower.Header.GroupId);
}
