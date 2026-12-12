using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaTargetStageTests;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies durable handoff boundaries across changes in authority.</summary>
public sealed class ReplicaStageVotingTests
{
    /// <summary>Promotion during a freeze and copy does not confer readiness to acknowledge an unapplied seal.</summary>
    /// <param name="replicas">Number of voters in either stable set.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task PromotionRequiresAppliedSeal(int replicas, CancellationToken token)
    {
        using var directory = new TempDirectory("joint-handoff");
        ImmutableArray<string> members = replicas == 3 ? ["a", "b", "c", "f"] : ["a", "b", "c", "d", "e", "f"];
        var freeze = new ReplicaSourceHandoffRecord(
            1, ReplicaTargetStageTests.Cluster, new(2, 2), ReplicaSourceHandoffAction.Freeze, Intent with { Source = Target, Target = Source, Slot = 6 });
        byte[] bytes = [14, 92];
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(bytes));
        var seal = new ReplicaTargetStageRecord(1, ReplicaTargetStageTests.Cluster, new(6, 2), ReplicaTargetStageAction.Seal, Intent, FrozenAt, 1, Digest: digest);
        await PrepareJointAsync(directory, members, freeze, bytes, seal, token);

        await using var recovered = OpenVoter(directory);
        await recovered.OpenAsync(token);
        var status = await recovered.GetStatusAsync(token);
        var ballot = new ElectionVoteRequest("f", 3, 5, 2) { EffectiveVoting = status.VotingConfiguration };
        _ = await Assert.That((await recovered.CheckPreVoteAsync(ballot, token)).RefusalCode).IsEqualTo(FollowerLogRefusal.StaleLog);
        _ = await Assert.That((await recovered.RequestVoteAsync(ballot, token)).RefusalCode).IsEqualTo(FollowerLogRefusal.StaleLog);
        var caughtUp = new ElectionVoteRequest("f", 3, 6, 2) { EffectiveVoting = status.VotingConfiguration };
        _ = await Assert.That((await recovered.CheckPreVoteAsync(caughtUp, token)).Granted).IsTrue();
        _ = await Assert.That((await recovered.RequestVoteAsync(caughtUp, token)).Granted).IsTrue();
        IFollowerLog log = recovered;
        _ = await Assert.That((await log.ReadSourceFencesAsync(6, token)).Length).IsEqualTo(1);
        var stage = await ReadStageAsync(log, 6, token);
        var replay = new HandoffStageRun(1, new HandoffLogPosition(7, 3));
        _ = await Assert.That(replay.Prepare(0, seal, stage)).IsNull();
        _ = await Assert.That((await replay.ReadResultsAsync(log, status.LastAppliedIndex, token))[0]).IsNull();
        _ = await Assert.That((await recovered.AdvanceAppliedAsync(6, token)).Success).IsTrue();
        _ = await Assert.That((await replay.ReadResultsAsync(log, 6, token))[0]!.Ready).IsEqualTo(seal.Position);
        _ = await Assert.That((await ReplicaHandoffImageReader.ReadChunkAsync(log, stage!, 0, token)).Span.SequenceEqual(bytes)).IsTrue();
    }

    private static async Task PrepareJointAsync(
        string directory, ImmutableArray<string> members, ReplicaSourceHandoffRecord freeze, byte[] bytes, ReplicaTargetStageRecord seal, CancellationToken token)
    {
        var incoming = 1UL << (members.Length - 1);
        var outgoing = incoming >> 1;
        var voters = incoming - 1;
        var replacement = (voters ^ outgoing) | incoming;
        await using var original = OpenVoter(directory);
        await original.OpenSeededAsync(token);
        await AppendVotingAsync(original, members, 1, voters, voters, token);
        var entry = new FollowerLogEntry(2, 2, ReplicaSourceHandoffCodec.Encode(freeze));
        _ = await Assert.That((await original.AppendAsync(new FollowerLogAppendRequest("a", 2, 1, 2, 1, new[] { entry }), token)).Success).IsTrue();
        await AppendAsVoterAsync(original, Chunk(Intent, 3, 0, bytes), token);
        await ApplyThroughAsync(original, 3, token);
        await AppendVotingAsync(original, members, 4, voters, replacement, token);
        var joint = (await original.GetStatusAsync(token)).VotingConfiguration!.Voting;
        var shared = (1UL << ((members.Length - 1) / 2)) - 1;
        _ = await Assert.That(joint.HasQuorum(shared | outgoing)).IsFalse();
        _ = await Assert.That(joint.HasQuorum(shared | incoming)).IsFalse();
        _ = await Assert.That(joint.HasQuorum(shared | outgoing | incoming)).IsTrue();
        await AppendVotingAsync(original, members, 5, replacement, replacement, token);
        await AppendAsVoterAsync(original, seal, token);
        _ = await Assert.That((await original.AdvanceCommitAsync(6, token)).Success).IsTrue();
    }

    private static FollowerLog OpenVoter(string directory)
    {
        var group = Target.ToString("N");
        var options = new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, LocalNodeId = "a" };
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, options);
    }

    private static async Task AppendVotingAsync(
        FollowerLog log, ImmutableArray<string> members, ulong index, ulong previous, ulong next, CancellationToken token)
    {
        var voting = new ReplicaVotingConfiguration(members.Length, previous, next);
        var record = new ReplicaVotingRecord(index, 2, members, in voting);
        var payload = new byte[ReplicaVotingRecordCodec.Measure(record)];
        ReplicaVotingRecordCodec.Write(record, payload);
        var request = new FollowerLogAppendRequest("a", 2, index - 1, index == 1 ? 0UL : 2UL, index - 1, new[] { new FollowerLogEntry(index, 2, payload) });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();
    }

    private static async Task AppendAsVoterAsync(FollowerLog log, ReplicaTargetStageRecord stage, CancellationToken token)
    {
        var index = stage.Position.Index;
        var request = new FollowerLogAppendRequest("a", 2, index - 1, 2, index - 1, new[] { new FollowerLogEntry(index, 2, ReplicaTargetStageCodec.Encode(stage)) });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
    }
}
