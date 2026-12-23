using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Checks configuration activation, rewind and recovery against the durable follower log.</summary>
public sealed class FollowerVotingLogTests
{
    private const string Group = "voter-change";
    private const ulong Abc = 0b00111;
    private const ulong Abd = 0b01011;

    /// <summary>An uncommitted joint entry activates immediately and a replacement append restores its predecessor.</summary>
    /// <param name="compact">Whether the predecessor is compacted into a snapshot before the joint entry.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RecoveredJointSuffixCanRollBack(bool compact, CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-rollback");
        await using (var log = Create(directory))
        {
            await log.OpenSeededAsync(cancellationToken);
            var stable = Configuration(1, Abc, Abc);
            await AppendAndCommitAsync(log, stable, cancellationToken);
            if (compact)
            {
                var snapshot = await FollowerSnapshotScenario.CompactThroughAsync(log, directory, 1, cancellationToken);
                _ = await Assert.That(snapshot.VotingConfiguration!.SameConfiguration(stable)).IsTrue();
            }
            else
            {
                _ = await log.AdvanceAppliedAsync(1, cancellationToken);
            }

            var joint = await log.AppendAsync(Append(Configuration(2, Abc, Abd), 1), cancellationToken);
            _ = await Assert.That(joint.Success).IsTrue();
        }

        await using var recovered = Create(directory);
        await recovered.OpenAsync(cancellationToken);
        var afterRestart = await recovered.GetStatusAsync(cancellationToken);
        _ = await Assert.That(afterRestart.CommitIndex).IsEqualTo(1UL);
        _ = await Assert.That(afterRestart.VotingConfiguration!.Voting.NewVoters).IsEqualTo(Abd);

        var overwritten = new FollowerLogEntry(2, 2, new byte[] { 1 });
        var replace = new FollowerLogAppendRequest("a", 2, 1, 1, 1, new[] { overwritten });
        _ = await Assert.That((await recovered.AppendAsync(replace, cancellationToken)).Success).IsTrue();

        var afterReplacement = await recovered.GetStatusAsync(cancellationToken);
        _ = await Assert.That(afterReplacement.VotingConfiguration!.Voting.NewVoters).IsEqualTo(Abc);
        _ = await Assert.That(afterReplacement.VotingConfiguration.Index).IsEqualTo(1UL);
    }

    /// <summary>Final configuration must follow a committed joint entry and excludes removed candidates while uncommitted.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FinalRequiresCommittedJointEntry(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-commit");
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAndCommitAsync(log, Configuration(1, Abc, Abc), cancellationToken);
        _ = await Assert.That((await log.AppendAsync(Append(Configuration(2, Abc, Abd), 1), cancellationToken)).Success).IsTrue();

        var premature = await log.AppendAsync(Append(Configuration(3, Abd, Abd), 1), cancellationToken);
        _ = await Assert.That(premature.RefusalCode).IsEqualTo(FollowerLogRefusal.LogMismatch);

        _ = await log.AdvanceCommitAsync(2, cancellationToken);
        var final = await log.AppendAsync(Append(Configuration(3, Abd, Abd), 2), cancellationToken);
        _ = await Assert.That(final.Success).IsTrue();
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That((status.CommitIndex, status.VotingConfiguration!.Index, status.VotingConfiguration.Voting.OldVoters))
                        .IsEqualTo((2UL, 3UL, Abd));

        var removed = await log.CheckPreVoteAsync(new ElectionVoteRequest("c", 2, 3, 1), cancellationToken);
        var learner = await log.CheckPreVoteAsync(new ElectionVoteRequest("e", 2, 3, 1), cancellationToken);
        var member = await log.CheckPreVoteAsync(new ElectionVoteRequest("d", 2, 3, 1), cancellationToken);
        _ = await Assert.That((removed.RefusalCode, learner.RefusalCode, member.Granted))
                        .IsEqualTo((FollowerLogRefusal.NotMember, FollowerLogRefusal.NotMember, true));
    }

    /// <summary>A caught-up learner cannot grant pre-votes or durable votes to another node.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LocalLearnerCannotVote(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("learner-vote");
        await using var log = Create(directory, "e");
        await log.OpenSeededAsync(cancellationToken);
        await AppendAndCommitAsync(log, Configuration(1, Abc, Abc), cancellationToken);

        var request = new ElectionVoteRequest("a", 2, 1, 1);
        var pre = await log.CheckPreVoteAsync(request, cancellationToken);
        var vote = await log.RequestVoteAsync(request, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);

        _ = await Assert.That((pre.RefusalCode, vote.RefusalCode, status.CurrentTerm, status.VotedFor))
                        .IsEqualTo((FollowerLogRefusal.NotMember, FollowerLogRefusal.NotMember, 1UL, string.Empty));
    }

    /// <summary>A conflicting configuration at a committed ballot position cannot raise the receiver term or count toward a quorum.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConflictingBallotLeavesTermUnchanged(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-conflicting-ballot");
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAndCommitAsync(log, Configuration(1, Abc, Abc), cancellationToken);

        var request = new ElectionVoteRequest("b", 2, 1, 1) { EffectiveVoting = Configuration(1, Abd, Abd) };
        var pre = await log.CheckPreVoteAsync(request, cancellationToken);
        var vote = await log.RequestVoteAsync(request, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That((pre.RefusalCode, vote.RefusalCode, status.CurrentTerm, status.VotedFor))
                        .IsEqualTo((FollowerLogRefusal.TopologyMismatch, FollowerLogRefusal.TopologyMismatch, 1UL, string.Empty));
    }

    /// <summary>A voter with the preceding configuration can still respond to an up-to-date candidate carrying the joint entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OlderVoterCanGrantJointBallot(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-ahead-ballot");
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAndCommitAsync(log, Configuration(1, Abc, Abc), cancellationToken);

        var request = new ElectionVoteRequest("b", 2, 2, 1) { EffectiveVoting = Configuration(2, Abc, Abd) };
        var pre = await log.CheckPreVoteAsync(request, cancellationToken);
        var vote = await log.RequestVoteAsync(request, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That((pre.Granted, vote.Granted, status.CurrentTerm, status.VotedFor)).IsEqualTo((true, true, 2UL, "b"));
    }

    /// <summary>An authenticated append carrying a different membership for a known committed identity cannot change the follower term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConflictingAppendLeavesTermUnchanged(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-conflicting-append");
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAndCommitAsync(log, Configuration(1, Abc, Abc), cancellationToken);

        var request = new FollowerLogAppendRequest("b", 2, 1, 1, 1, ReadOnlyMemory<FollowerLogEntry>.Empty)
        {
            EffectiveVoting = Configuration(1, Abd, Abd),
        };
        var result = await log.AppendAsync(request, ReadOnlyMemory<byte>.Empty, 0, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That((result.Success, result.RefusalCode, status.CurrentTerm, status.CommitIndex))
                        .IsEqualTo((false, FollowerLogRefusal.TopologyMismatch, 1UL, 1UL));
    }

    /// <summary>A leader may advertise a joint identity that the follower is learning in this append.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendCarriesNewJointConfiguration(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-joint-append");
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        await AppendAndCommitAsync(log, Configuration(1, Abc, Abc), cancellationToken);

        var next = Configuration(2, Abc, Abd);
        var request = Append(next, 1) with { EffectiveVoting = next };
        var accepted = await log.AppendAsync(request, ReadOnlyMemory<byte>.Empty, 0, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That(accepted.Success).IsTrue();
        _ = await Assert.That(status.VotingConfiguration!.SameConfiguration(next)).IsTrue();
        _ = await Assert.That(status.CommitIndex).IsEqualTo(1UL);
    }

    /// <summary>A stale effective configuration cannot mark a matching snapshot or its receiving replica incomplete.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConflictingInstallLeavesReplicaComplete(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("voter-conflicting-install");
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        var stable = Configuration(1, Abc, Abc);
        await AppendAndCommitAsync(log, stable, cancellationToken);
        var image = new GroupSnapshot(Group, ReadOnlyMemory<byte>.Empty, 0, 1, 1, 1, [], TimeProvider.System.GetUtcNow().UtcDateTime)
        {
            VotingConfiguration = stable,
        };
        var leader = new StateInstallLeader(2, "b", true) { EffectiveVoting = Configuration(1, Abd, Abd) };

        var refused = await log.BeginStateInstallAsync(leader, image.LastIncludedIndex, image.TopologyFingerprint, image.ConfigurationGeneration, image, cancellationToken);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That((refused, status.CurrentTerm, status.MemberState, status.CommitIndex))
                        .IsEqualTo((FollowerLogRefusal.TopologyMismatch, 1UL, GroupMemberState.Complete, 1UL));
    }

    /// <summary>Old ballots, appends and snapshot offers cannot reopen a compacted voter set after restart.</summary>
    /// <param name="local">The restarting voter or its retired peer.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments("a")]
    [Arguments("c")]
    public async Task RetiredVoterStaysFenced(string local, CancellationToken token)
    {
        using var directory = new TempDirectory("retired-voter");
        var old = Configuration(1, Abc, Abc);
        GroupSnapshot previous;
        await using (var log = Create(directory, local))
        {
            await log.OpenSeededAsync(token);
            await AppendAndCommitAsync(log, old, token);
            previous = await FollowerSnapshotScenario.CompactThroughAsync(log, directory, 1, token);
            await AppendAndCommitAsync(log, Configuration(2, Abc, Abd), token);
            await AppendAndCommitAsync(log, Configuration(3, Abd, Abd), token);
            _ = await FollowerSnapshotScenario.CompactThroughAsync(log, directory, 3, token);
        }

        await using var recovered = Create(directory, local);
        await recovered.OpenAsync(token);
        var before = await recovered.GetStatusAsync(token);
        _ = await Assert.That(before.VotingConfiguration!.CanVote("c")).IsFalse();
        var ballot = new ElectionVoteRequest(string.Equals(local, "c", StringComparison.Ordinal) ? "a" : "c", 4, 3, 1) { EffectiveVoting = old };
        var pre = await recovered.CheckPreVoteAsync(ballot, token);
        var vote = await recovered.RequestVoteAsync(ballot, token);
        _ = await Assert.That((pre.RefusalCode, vote.RefusalCode)).IsEqualTo((FollowerLogRefusal.NotMember, FollowerLogRefusal.NotMember));
        var append = new FollowerLogAppendRequest("c", 4, 1, 1, 1, ReadOnlyMemory<FollowerLogEntry>.Empty) { EffectiveVoting = old };
        var delayed = await recovered.AppendAsync(append, ReadOnlyMemory<byte>.Empty, 0, token);
        _ = await Assert.That(delayed.RefusalCode).IsEqualTo(FollowerLogRefusal.NotMember);
        var former = new StateInstallLeader(4, "c", true) { EffectiveVoting = old };
        var refusal = await recovered.BeginStateInstallAsync(former, 1, previous.TopologyFingerprint, previous.ConfigurationGeneration, previous, token);
        _ = await Assert.That(refusal).IsNotNull();
        var after = await recovered.GetStatusAsync(token);
        _ = await Assert.That((after.CurrentTerm, after.VotedFor, after.CommitIndex, after.LastLogIndex, after.MemberState))
            .IsEqualTo((before.CurrentTerm, before.VotedFor, 3UL, 3UL, GroupMemberState.Complete));
        var current = new ElectionVoteRequest("d", 2, 3, 1) { EffectiveVoting = before.VotingConfiguration };
        _ = await Assert.That((await recovered.RequestVoteAsync(current, token)).Granted).IsEqualTo(string.Equals(local, "a", StringComparison.Ordinal));
    }

    private static FollowerLog Create(string directory, string nodeId = "a") => new(
        directory,
        Group,
        GroupComposition.Create(Group),
        NullLogger<FollowerLog>.Instance,
        new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, LocalNodeId = nodeId });

    private static ReplicaVotingRecord Configuration(ulong index, ulong oldVoters, ulong newVoters)
    {
        var voting = new ReplicaVotingConfiguration(5, oldVoters, newVoters);
        return new ReplicaVotingRecord(index, 1, ["a", "b", "c", "d", "e"], in voting);
    }

    private static FollowerLogAppendRequest Append(ReplicaVotingRecord entry, ulong commit)
    {
        var payload = new byte[ReplicaVotingRecordCodec.Measure(entry)];
        ReplicaVotingRecordCodec.Write(entry, payload);
        var previousTerm = entry.Index == 1 ? 0UL : entry.Term;
        return new FollowerLogAppendRequest("a", entry.Term, entry.Index - 1, previousTerm, commit, new[] { new FollowerLogEntry(entry.Index, entry.Term, payload) });
    }

    private static async Task AppendAndCommitAsync(FollowerLog log, ReplicaVotingRecord entry, CancellationToken cancellationToken)
    {
        _ = await Assert.That((await log.AppendAsync(Append(entry, entry.Index - 1), cancellationToken)).Success).IsTrue();
        _ = await log.AdvanceCommitAsync(entry.Index, cancellationToken);
    }
}
