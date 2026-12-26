using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeReplaySetup;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTransferTests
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

        // A voting change cannot cross a live range pin. Start both transfers in the new stable configuration.
        var left = Parent with { End = ulong.MaxValue };
        var right = new RangeRoute(Guid.NewGuid(), ulong.MaxValue, Parent.End, Target.GroupId, 1);
        var incoming = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 3, [left], [Child with { End = left.End }]);
        var outgoing = new RangeChange(
            Guid.NewGuid(),
            Guid.NewGuid(),
            3,
            1,
            [right],
            [right with { Id = Guid.NewGuid(), Owner = Source.GroupId, Epoch = 2 }]);
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, outgoing), Position = new HandoffLogPosition(4, 2), Freeze = new HandoffLogPosition(4, 2) };
        var bytes = await ExportValuesAsync(token);
        var (chunk, seal) = JointStage(incoming, bytes);
        await PrepareJointAsync(directory, members, freeze, chunk, seal, token);

        await using var recovered = OpenVoter(directory);
        await recovered.OpenAsync(token);
        var status = await recovered.GetStatusAsync(token);
        var ballot = new ElectionVoteRequest("f", 3, 5, 2) { EffectiveVoting = status.VotingConfiguration };
        _ = await Assert.That((await recovered.CheckPreVoteAsync(ballot, token)).RefusalCode).IsEqualTo(FollowerLogRefusal.StaleLog);
        _ = await Assert.That((await recovered.RequestVoteAsync(ballot, token)).RefusalCode).IsEqualTo(FollowerLogRefusal.StaleLog);
        var caughtUp = new ElectionVoteRequest("f", 3, 6, 2) { EffectiveVoting = status.VotingConfiguration };
        _ = await Assert.That((await recovered.CheckPreVoteAsync(caughtUp, token)).Granted).IsTrue();
        _ = await Assert.That((await recovered.RequestVoteAsync(caughtUp, token)).Granted).IsTrue();
        var log = recovered;
        var catalog = JointCatalog(incoming, outgoing, in left, in right);
        var participant = new RangeParticipant(
            ClusterId,
            Target.GroupId,
            () => catalog,
            UnusedPayload(),
            static (_, _) => throw new InvalidOperationException());
        _ = await Assert.That((status.LastAppliedIndex, status.CommitIndex)).IsEqualTo((5UL, 6UL));
        var before = (await participant.RestoreAsync(log, status.LastAppliedIndex, token))!;
        _ = await Assert.That(before.ForkReplay().Latest(outgoing.Attempt)).IsEqualTo(freeze);
        _ = await Assert.That(before.ForkReplay().Latest(incoming.Attempt)!.Step).IsEqualTo(RangeTransferStep.Chunk);
        _ = await Assert.That(before.CanReconfigure(5, 3)).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(before, static input => input.ForkReplay().Reconfigure(7));
        var entry = (await log.ReadEntriesAsync(6, 1, token)).Entries[0];
        var after = await participant.ApplyAsync(RangeTransferRecord.Decode(entry.PayloadSpan), token);
        _ = await Assert.That((await recovered.AdvanceAppliedAsync(6, token)).Success).IsTrue();
        _ = await Assert.That(after.ForkReplay().Latest(incoming.Attempt)).IsEqualTo(seal);
        _ = await Assert.That(after.ForkReplay().Latest(outgoing.Attempt)).IsEqualTo(freeze);
        var activation = seal with { Step = RangeTransferStep.Activate, Position = new HandoffLogPosition(7, 3), Decision = new HandoffLogPosition(8, 3) };
        await using var stream = await RangeParticipantStage.OpenAsync(log, activation, token);
        var restored = new byte[bytes.Length];
        await stream.ReadExactlyAsync(restored, token);
        _ = await Assert.That(stream.Length).IsEqualTo(bytes.LongLength);
        _ = await Assert.That(restored.AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    private static async Task PrepareJointAsync(
        string directory,
        ImmutableArray<string> members,
        RangeTransferRecord freeze,
        RangeTransferRecord chunk,
        RangeTransferRecord seal,
        CancellationToken token)
    {
        var incoming = 1UL << (members.Length - 1);
        var outgoing = incoming >> 1;
        var voters = incoming - 1;
        var replacement = (voters ^ outgoing) | incoming;
        await using var original = OpenVoter(directory);
        await original.OpenSeededAsync(token);
        await AppendVotingAsync(original, members, 1, voters, voters, token);
        await AppendVotingAsync(original, members, 2, voters, replacement, token);
        var joint = (await original.GetStatusAsync(token)).VotingConfiguration!.Voting;
        var shared = (1UL << ((members.Length - 1) / 2)) - 1;
        _ = await Assert.That(joint.HasQuorum(shared | outgoing)).IsFalse();
        _ = await Assert.That(joint.HasQuorum(shared | incoming)).IsFalse();
        _ = await Assert.That(joint.HasQuorum(shared | outgoing | incoming)).IsTrue();
        await AppendVotingAsync(original, members, 3, replacement, replacement, token);
        _ = await Assert.That((await original.AdvanceAppliedAsync(3, token)).Success).IsTrue();
        var image = Image(Target) with
        {
            Applied = new HandoffLogPosition(3, 2),
            Configuration = 3,
            Owned = [freeze.Identity.Parent],
            Floors = [new RangeRejectionFloor(freeze.Identity.Start, freeze.Identity.End, -1)],
        };
        IFollowerLog capture = original;
        capture.BindRangeCapture(ClusterId, _ => image.Pack());
        _ = await Assert.That(await original.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        await AppendAsVoterAsync(original, freeze, token);
        await AppendAsVoterAsync(original, chunk, token);
        _ = await Assert.That((await original.AdvanceCommitAsync(5, token)).Success).IsTrue();
        _ = await Assert.That((await original.AdvanceAppliedAsync(5, token)).Success).IsTrue();
        await AppendAsVoterAsync(original, seal, token);
        _ = await Assert.That((await original.AdvanceCommitAsync(6, token)).Success).IsTrue();
    }

    private static FollowerLog OpenVoter(string directory)
    {
        var group = Target.StorageId;
        var options = new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, LocalNodeId = "a" };
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, options, ClusterId);
    }

    private static async Task AppendVotingAsync(
        FollowerLog log,
        ImmutableArray<string> members,
        ulong index,
        ulong previous,
        ulong next,
        CancellationToken token)
    {
        var voting = new ReplicaVotingConfiguration(members.Length, previous, next);
        var record = new ReplicaVotingRecord(index, 2, members, in voting);
        var payload = new byte[ReplicaVotingRecordCodec.Measure(record)];
        ReplicaVotingRecordCodec.Write(record, payload);
        var request = new FollowerLogAppendRequest("a", 2, index - 1, index == 1 ? 0UL : 2UL, index - 1, new[] { new FollowerLogEntry(index, 2, payload) });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();
    }

    private static async Task AppendAsVoterAsync(FollowerLog log, RangeTransferRecord stage, CancellationToken token)
    {
        var index = stage.Position.Index;
        var request = new FollowerLogAppendRequest("a", 2, index - 1, 2, index - 1, new[] { new FollowerLogEntry(index, 2, stage.Encode()) });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
    }

    private static (RangeTransferRecord Chunk, RangeTransferRecord Seal) JointStage(RangeChange incoming, byte[] bytes)
    {
        var chunk = new RangeTransferRecord(
            RangeHandoffProof.Identity(ClusterId, incoming),
            new HandoffLogPosition(5, 2),
            RangeTransferStep.Chunk,
            Cut,
            0,
            ReplicaTargetStageDigest.Hash(bytes),
            bytes);
        var seal = new RangeTransferRecord(
            chunk.Identity,
            new HandoffLogPosition(6, 2),
            RangeTransferStep.Seal,
            Cut,
            1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
            Seal: new HandoffLogPosition(6, 2));
        return (chunk, seal);
    }

    private static CatalogCheckpoint JointCatalog(RangeChange incoming, RangeChange outgoing, in RangeRoute left, in RangeRoute right)
    {
        var catalog = Catalog(new RangeDecision(incoming, 6));
        var ranges = catalog.Ranges!;
        return catalog with
        {
            Ranges = ranges with
            {
                Routes = [left, right],
                Metadata = ranges.Metadata with { Decisions = [new RangeDecision(incoming, 6), new RangeDecision(outgoing, 7)] },
            },
        };
    }
}
