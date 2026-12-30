using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// A committer leading from any slot names itself as leader and sender, gets a sender for every other slot, and checks only those slots
/// before it compacts.
/// </summary>
[Immutable]
public sealed class LeaderSlotTests : ServerUnitTestBase
{
    private static readonly byte[] Fingerprint = [9, 8, 7];

    /// <summary>Past the retention limit, leaving every follower behind would cost the write majority, so the advice refuses and names no slot.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AdviceKeepsWriteMajority(CancellationToken cancellationToken)
    {
        var eligibility = new ReplicaEligibility(3);
        var ready = new ReplicaProgress(1, 0, 0, 0, Fingerprint, 1);
        _ = eligibility.TryMarkReady(0, in ready);
        _ = eligibility.TryMarkReady(1, in ready);
        _ = eligibility.TryMarkReady(2, in ready);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        await using var coordinator = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(3, 0, 0, 2), new IdlePipeline(), ReplicaFaultHooks.CreateNoOp(), idempotency) { ObserveTimeProvider = TimeProvider.System, BudgetTimeProvider = TimeProvider.System };

        var (refusal, leaveBehind) = await ReplicaLogCompactionStep.AdviseFollowersAsync(coordinator, eligibility, true, 5UL, TimeProvider.System, cancellationToken);

        _ = await Assert.That(refusal).IsEqualTo(ReplicaLogCompactionOutcome.FollowerBehind);
        _ = await Assert.That(leaveBehind).IsEqualTo(0UL);
    }

    /// <summary>
    /// A committer of node n2 leading group n1 starts with its own slot 1 ready, commits a write with slot 2 while slot 0 is down, never
    /// sends to itself, and keeps verifying slot 0 as the one slot not ready.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CommitterLeadsFromSlotOne(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-leader-slot-committer");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var gateway = new ScriptedGateway();
        gateway.Set("n1", FollowerMode.Down);
        await using var committer = new ReplicaGroupCommitter(
            registry,
            new FixedLocator(),
            gateway,
            new StubCache(),
            ("n1", "n2"),
            new ReplicaTopologyStamp(Fingerprint, 1),
            NullLogger<ReplicaGroupCommitter>.Instance)
        {
            Clock = TimeProvider.System,
            ShutdownTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
            Recovery = ReplicaCommitterDoubles.RecoveryLifecycle.Recovered(),
            Applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance, "n1", "n2"),
        };

        await committer.CommitSetAsync(NewOperationId(), "cache", "k1", Entry("k1"), cancellationToken);
        var verification = await committer.VerifyReplicasAsync(cancellationToken);

        var eligibility = registry.EligibilityFor("n1");
        _ = await Assert.That((eligibility.CanCountInWriteQuorum(0), eligibility.CanCountInWriteQuorum(1), eligibility.CanCountInWriteQuorum(2))).IsEqualTo((false, true, true));
        _ = await Assert.That(verification).IsEqualTo(ReplicaVerification.Pending);
        _ = await Assert.That(committer.Probe.LeaderReplicaIndex).IsEqualTo(1);
        var toSelf = 0;
        var toThird = 0;
        foreach (var append in gateway.Appends)
        {
            toSelf += string.Equals(append.Node, "n2", StringComparison.Ordinal) ? 1 : 0;
            toThird += string.Equals(append.Node, "n3", StringComparison.Ordinal) ? 1 : 0;
        }

        _ = await Assert.That((toSelf, toThird)).IsEqualTo((0, 1));
    }

    /// <summary>The compaction check asks every follower slot but the leader's, which is not a follower of itself.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CompactionIgnoresLeaderSlot(CancellationToken cancellationToken)
    {
        var eligibility = new ReplicaEligibility(3);
        var ready = new ReplicaProgress(1, 0, 0, 0, Fingerprint, 1);
        _ = eligibility.TryMarkReady(0, in ready);
        _ = eligibility.TryMarkReady(1, in ready);
        var options = new ReplicaCommitCoordinatorOptions(3, 0, 0, 2);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        await using var atTwo = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(3, 0, 0, 2, 2), new IdlePipeline(), ReplicaFaultHooks.CreateNoOp(), idempotency) { ObserveTimeProvider = TimeProvider.System, BudgetTimeProvider = TimeProvider.System };
        await using var atZero = new ReplicaCommitCoordinator(options, new IdlePipeline(), ReplicaFaultHooks.CreateNoOp(), idempotency) { ObserveTimeProvider = TimeProvider.System, BudgetTimeProvider = TimeProvider.System };
        var clock = new FakeTimeProvider();

        var leaderAtTwo = await ReplicaLogCompactionStep.AwaitFollowersAsync(atTwo, eligibility, false, 0UL, clock, cancellationToken);
        var leaderAtZero = await ReplicaLogCompactionStep.AwaitFollowersAsync(atZero, eligibility, false, 0UL, clock, cancellationToken);

        _ = await Assert.That(leaderAtTwo).IsNull();
        _ = await Assert.That(leaderAtZero).IsEqualTo(ReplicaLogCompactionOutcome.FollowerNotReady);
    }

    /// <summary>A finalized replacement no longer retains the old log for the departed member.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task CompactionSkipsRetiredSlot(CancellationToken token)
    {
        var record = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], new ReplicaVotingConfiguration(4, 0b1011, 0b1011));
        var eligibility = new ReplicaEligibility(record);
        await using var coordinator = CreateCoordinator(eligibility);
        var ready = new ReplicaProgress(5, 4, 4, 2, Fingerprint, 1);
        foreach (var slot in new[] { 0, 1, 3 })
        {
            coordinator.AdmitReplica(slot, 4);
            _ = await Assert.That(eligibility.TryMarkReady(slot, in ready)).IsTrue();
        }

        var status = new FollowerLogStatus("n1", Fingerprint, 1, 2, string.Empty, 4, 2, 4, 4, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = record,
        };
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetStatusAsync(token).ReturnsAsync(ValueTask.FromResult(status));
        _ = log.AdvanceAppliedAsync(4UL, token).ReturnsAsync(Task.FromResult(new FollowerLogAppliedResult(true, string.Empty, 4)));
        var result = await ReplicaLogCompactionStep.RunAsync(
            log.Object,
            coordinator,
            (eligibility, false, ReplicaLogCompactionStep.NoSlots),
            4,
            OwnedLogTestKit.Durable(),
            static (_, _) => Task.FromResult(GroupCompactionOutcome.Compacted),
            token);

        _ = await Assert.That(result).IsEqualTo(ReplicaLogCompactionOutcome.Compacted);
        eligibility.Forget(3);
        var refused = await ReplicaLogCompactionStep.AwaitFollowersAsync(coordinator, eligibility, false, 4, TimeProvider.System, token);
        _ = await Assert.That(refused).IsEqualTo(ReplicaLogCompactionOutcome.FollowerNotReady);
    }

    /// <summary>Compaction may leave followers behind only when the retained slots cover both majorities.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task JointRetentionRequiresBothMajorities(CancellationToken token)
    {
        var record = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], new ReplicaVotingConfiguration(4, 0b0111, 0b1011));
        var eligibility = new ReplicaEligibility(record);
        await using var coordinator = CreateCoordinator(eligibility);
        var ready = new ReplicaProgress(4, 3, 3, 2, Fingerprint, 1);
        for (var slot = 0; slot < eligibility.ReplicaCount; slot++)
            _ = await Assert.That(eligibility.TryMarkReady(slot, in ready)).IsTrue();

        coordinator.AdmitReplica(0, 4);
        coordinator.AdmitReplica(1, 4);
        var (refusal, leaveBehind) = await ReplicaLogCompactionStep.AdviseFollowersAsync(coordinator, eligibility, true, 4, TimeProvider.System, token);
        _ = await Assert.That(refusal).IsNull();
        _ = await Assert.That(leaveBehind).IsEqualTo(0b1100UL);
        _ = await Assert.That(eligibility.HasWriteMajority(excluded: 0b1010)).IsFalse();
        _ = await Assert.That(eligibility.HasWriteMajority(excluded: 0b0110)).IsFalse();

        var next = new ReplicaVotingRecord(4, 2, ["n1", "n2", "n5", "n4"], record.Voting);
        var stale = await ReplicaLogCompactionStep.AwaitFollowersAsync(coordinator, new ReplicaEligibility(next), true, 4, TimeProvider.System, token);
        _ = await Assert.That(stale).IsEqualTo(ReplicaLogCompactionOutcome.NotReady);
    }

    /// <summary>A node leading a group it does not own takes its own slot and names itself, not the group, as leader and sender.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ProbeHeaderNamesThisNode(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-leader-slot-probe");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var probe = new ReplicaVerificationProbe(
            registry,
            new FixedLocator(),
            IReplicaRpcGateway.Mock(MockBehavior.Strict).Object,
            ("n1", "n2"),
            Fingerprint,
            1,
            NullLogger.Instance);

        var (members, header) = probe.BuildMembership(5UL);

        _ = await Assert.That(probe.LeaderReplicaIndex).IsEqualTo(1);
        _ = await Assert.That(members[1]).IsEqualTo("n2");
        _ = await Assert.That((header.GroupId, header.LeaderNodeId, header.SenderNodeId, header.Term)).IsEqualTo(("n1", "n2", "n2", 5UL));
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(
            registry,
            static served => _ = new ReplicaVerificationProbe(
                served,
                new FixedLocator(),
                IReplicaRpcGateway.Mock(MockBehavior.Strict).Object,
                ("n1", "n9"),
                Fingerprint,
                1,
                NullLogger.Instance));
    }

    /// <summary>The senders of a leader at slot 1 serve slots 0 and 2, in slot order.</summary>
    [Test]
    public async Task SendersServeFollowerSlots()
    {
        var header = new ReplicaRpcHeader("n1", Fingerprint, 1, 1, "n2", "n2");
        var status = new FollowerLogStatus("n1", Fingerprint, 1, 1, string.Empty, 0, 0, 0, 0, FollowerLogReadiness.Ready, GroupMemberState.Complete);
        var senders = ReplicaFollowerSenders.Create(
            IReplicaRpcGateway.Mock(MockBehavior.Strict).Object,
            ["n1", "n2", "n3"],
            1,
            in status,
            in header,
            new ReplicaFollowerSenders.SenderTiming(TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5), TimeProvider.System),
            static _ => { });
        try
        {
            _ = await Assert.That(senders.Length).IsEqualTo(2);
            _ = await Assert.That((senders[0].NodeId, senders[1].NodeId)).IsEqualTo(("n1", "n3"));
        }
        finally
        {
            foreach (var sender in senders)
                await sender.DisposeAsync();
        }
    }

    /// <summary>A reused slot must not inherit readiness from the preceding voter set during publication.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReusedSlotRequiresCurrentEligibility(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-reused-slot");
        string[] groups = ["n1"];
        await SeededLogs.SeedGroupsAsync(dir, groups, token);
        await using var registry = new ReplicaGroupRegistry(
            dir,
            groups,
            3,
            Fingerprint,
            1,
            NullLoggerFactory.Instance,
            new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = new FakeTimeProvider(),
        };
        await registry.OpenAsync(token);
        var previous = new ReplicaVotingRecord(3, 2, ["n1", "n2", "n3", "n4"], new ReplicaVotingConfiguration(4, 11, 11));
        var eligibility = registry.ConfigureEligibility("n1", previous);
        var progress = new ReplicaProgress(4, 3, 3, 2, Fingerprint, 1);
        foreach (var slot in new[] { 0, 1, 3 })
            _ = await Assert.That(eligibility.TryMarkReady(slot, in progress)).IsTrue();
        _ = await Assert.That(eligibility.AllCanCountInWriteQuorum()).IsTrue();

        var joint = new ReplicaVotingRecord(4, 2, ["n1", "n2", "n5", "n4"], new ReplicaVotingConfiguration(4, 11, 7));
        var probe = new ReplicaVerificationProbe(registry, new FixedLocator(), new ScriptedGateway(), ("n1", "n2"), Fingerprint, 1, NullLogger.Instance);
        probe.ConfigureVoting(joint);
        var status = new FollowerLogStatus("n1", Fingerprint, 1, 2, string.Empty, 4, 2, 4, 4, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = joint,
        };
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetCommitReadinessAsync(2UL, token).ReturnsAsync(new ValueTask<(FollowerLogStatus Status, bool CanCommit)>((status, true)));
        var result = await probe.ProbeAsync(log.Object, 2, false, token);
        _ = await Assert.That(result.Verdict).IsEqualTo(ReplicaVerification.Pending);
    }

    /// <summary>Periodic verification renews quorum contact before admitting any follower to the write quorum.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VerificationRenewsQuorumContact(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-verification-contact");
        string[] groups = ["n1"];
        await SeededLogs.SeedGroupsAsync(dir, groups, cancellationToken);
        var clock = new FakeTimeProvider();
        await using var registry = new ReplicaGroupRegistry(
            dir,
            groups,
            3,
            Fingerprint,
            1,
            NullLoggerFactory.Instance,
            new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = clock,
        };
        await registry.OpenAsync(cancellationToken);
        ReplicaReadinessProbe.UnverifyFollowers(registry.EligibilityFor("n1"), 1);
        var ready = new FollowerLogStatus("n1", Fingerprint, 1, 2, string.Empty, 1, 2, 0, 0, FollowerLogReadiness.Ready, GroupMemberState.Complete);
        var log = IFollowerLog.Mock(MockBehavior.Strict);
        _ = log.GetCommitReadinessAsync(2UL, cancellationToken).ReturnsAsync(new ValueTask<(FollowerLogStatus Status, bool CanCommit)>((ready, true)));

        var state = registry.StateFor("n1");
        state.SetElectionDriven(true);
        _ = state.BecomeLeader(2UL);
        clock.Advance(state.Options.ElectionTimeout);
        _ = await Assert.That(state.HasQuorumContact(1, state.Options.ElectionTimeout)).IsFalse();

        var gateway = new ScriptedGateway();
        gateway.Set("n1", FollowerMode.Mismatch);
        gateway.Set("n3", FollowerMode.Mismatch);
        var probe = new ReplicaVerificationProbe(registry, new FixedLocator(), gateway, ("n1", "n2"), Fingerprint, 1, NullLogger.Instance);
        var leaderLog = log.Object;
        _ = await probe.ProbeAsync(leaderLog, 2UL, false, cancellationToken);

        _ = await Assert.That(gateway.Requests).IsEqualTo(2);
        _ = await Assert.That(state.HasQuorumContact(1, state.Options.ElectionTimeout)).IsTrue();
        _ = await Assert.That(registry.EligibilityFor("n1").CanCountInWriteQuorum(0)).IsFalse();

        _ = state.BecomeLeader(3UL);
        clock.Advance(state.Options.ElectionTimeout);
        _ = await probe.ProbeAsync(leaderLog, 2UL, false, cancellationToken);

        _ = await Assert.That(gateway.Requests).IsEqualTo(4);
        _ = await Assert.That(state.HasQuorumContact(1, state.Options.ElectionTimeout)).IsFalse();
    }

    private static ReplicaCommitCoordinator CreateCoordinator(ReplicaEligibility eligibility)
    {
        var options = new ReplicaCommitCoordinatorOptions(eligibility.ReplicaCount, 0, 0, 2) { Voting = eligibility.Voting };
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        return new ReplicaCommitCoordinator(options, new IdlePipeline(), ReplicaFaultHooks.CreateNoOp(), idempotency, eligibility)
        {
            VotingRecord = eligibility.Configuration,
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
        };
    }

    /// <summary>Places n1, n2 and n3 in slots 0, 1 and 2 of every group.</summary>
    private sealed class FixedLocator : IReplicaGroupLocator
    {
        public int ReplicaCount => 3;

        public void GetReplicaGroup(string originalOwnerNodeId, Span<string> destination)
        {
            destination[0] = "n1";
            destination[1] = "n2";
            destination[2] = "n3";
        }
    }

    /// <summary>Commit pipeline double that is never asked to do anything by the checks under test.</summary>
    private sealed class IdlePipeline : IReplicaCommitPipeline
    {
        public ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken) =>
            ValueTask.FromException<ReplicaDurableAcknowledgement>(new InvalidOperationException("No entry is committed by these checks."));

        public ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public void RecordLaggingReplica(int replicaIndex, ulong logIndex)
        {
        }
    }
}
