using System;
using System.Buffers.Binary;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks exact recovery of a range participant from a verified checkpoint and committed suffix.</summary>
public sealed class RangeTransferReplayTests
{
    private static readonly Guid Cluster = Guid.NewGuid();
    private static readonly HandoffLogPosition Freeze = new(45, 10);
    private static readonly Guid Source = Guid.NewGuid();
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly Guid Target = Guid.NewGuid();

    private static readonly RangeTransferIdentity Intent = new(
        Cluster,
        Guid.NewGuid(),
        Guid.NewGuid(),
        Parent,
        0,
        Parent.End,
        Target,
        1,
        1,
        null,
        HandoffBoundary.FromKey("cache", "abc"u8));

    private static readonly RangeTransferRecord First = Chunk(1, 0, [1, 2]);

    private static readonly RangeTransferRecord Second = Chunk(6, 1, [3, 4]);

    /// <summary>A delayed coordinator can retry a committed chunk after a leader change without invalidating the WAL.</summary>
    [Test]
    public async Task DelayedChunkIsRetryableOnlyBeforeAppend()
    {
        var image = RangeGroupImage.Unpack(Snapshot().RangeImage.Span);
        var prefix = new RangeServingPrefix(image);
        var duplicate = First with { Position = new HandoffLogPosition(6, 3) };
        var next = Second with { Position = duplicate.Position };
        var refusal = NodeExceptionAssert.For<ServerCallException>().Throws(
            prefix,
            duplicate,
            static (current, retry) => _ = ReplicaGroupCommitterCommits.PreviewRangeProposal(current, retry.Encode(), retry.Position));
        _ = await Assert.That(refusal.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        Reject(prefix.ForkReplay(), duplicate);
        var pending = ReplicaGroupCommitterCommits.PreviewRangeProposal(prefix, next.Encode(), next.Position);
        _ = await Assert.That(pending.Latest(Intent.Attempt)!.Sequence).IsEqualTo(2);
        _ = await Assert.That(prefix.ForkReplay().Latest(Intent.Attempt)!.Sequence).IsEqualTo(1);
    }

    /// <summary>A restored cursor cannot accept an old suffix, missing chunk or unconfirmed activation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PartialStageReplaysUntilPublication(CancellationToken token)
    {
        using var directory = new TempDirectory("range-replay");
        var snapshot = Snapshot();
        var storage = new GroupSnapshotStore(directory, snapshot.GroupId, rangeCluster: Cluster);
        await storage.PublishAsync(snapshot, token);
        var reopened = new GroupSnapshotStore(directory, snapshot.GroupId, rangeCluster: Cluster);
        var restored = await Assert.That(await reopened.ReadPublishedAsync(token)).IsNotNull();
        var image = RangeGroupImage.Unpack(restored.RangeImage.Span);
        var (seal, activation, publish) = await ReplayToPublicationAsync(image);
        var complete = image with
        {
            Applied = publish.Position,
            Receipts =
            [
                new GroupIdempotencyRecord(
                    "scope",
                    "00000000000a70008000000000000000",
                    Encoding.UTF8.GetBytes("identity"),
                    Encoding.UTF8.GetBytes("removed"),
                    GroupRecordKind.UserMutation,
                    DateTime.UnixEpoch,
                    DateTime.UnixEpoch,
                    44,
                    10) { RoutingKey = Encoding.UTF8.GetBytes("abc") },
            ],
            Imports = [new RangeReceiptImport(0, Intent.Attempt, Source, activation.Position)],
            History = [First.Encode(), Second.Encode(), seal.Encode(), activation.Encode(), publish.Encode()],
        };
        var terminal = RangeGroupImage.Unpack(complete.Pack()).Restore();
        var serving = complete with
        {
            Grants = [new RangeGrantState("cache", 1, 10, 10, 10, 1, []), new RangeGrantState("other", 1, 10, 10, 10, 0, [])],
            Floors = [new RangeRejectionFloor(0, Parent.End, -1)],
        };
        var target = RangeServingPrefix.Recover(Cluster, Target.ToString("N"), 1, publish.Position, serving.Pack());
        _ = await Assert.That(target.Covers(Cluster, 9, 1, 3, "cache", "abc")).IsTrue();
        _ = await Assert.That(target.Covers(Cluster, 9, 1, 3, "other", "abc")).IsFalse();
        var broad = serving with { Owned = [Parent with { Owner = Target }] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(broad, static input => input.Pack());
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(complete, static input => (input with { Imports = [] }).Pack());
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (complete, activation),
            static input => (input.complete with { Imports = [new RangeReceiptImport(0, Intent.Attempt, Target, input.activation.Position)] }).Pack());
        IFollowerLogSnapshotStore compact = reopened;
        var replacement = snapshot with { LastIncludedIndex = 9, CommitIndex = 9, LastIncludedTerm = 3, RangeImage = complete.Pack() };
        _ = await compact.PublishVerifiedAsync(replacement, token, 5);
        var installed = await Assert.That(await storage.ReadPublishedAsync(token)).IsNotNull();
        var afterCompaction = RangeGroupImage.Unpack(installed.RangeImage.Span).Restore();
        _ = await Assert.That(afterCompaction.Last).IsEqualTo(publish.Position);
        _ = await Assert.That(afterCompaction.Pins(9)).IsFalse();
        _ = await Assert.That(terminal.Latest(Intent.Attempt)?.Step).IsEqualTo(RangeTransferStep.Publish);
        _ = await Assert.That(terminal.Pins(9)).IsFalse();
    }

    /// <summary>Only a bounded suffix may be reused. A committed abort never reopens for late bytes.</summary>
    [Test]
    public async Task PrecopyBudgetAndAbortAreIrrevocable()
    {
        _ = await Assert.That(HandoffPrecopy.WithinRetention(2, 1UL + HandoffPrecopy.MaximumEntries)).IsTrue();
        _ = await Assert.That(HandoffPrecopy.WithinRetention(2, 2UL + HandoffPrecopy.MaximumEntries)).IsFalse();
        var replay = Snapshot().RangeImage;
        var state = RangeGroupImage.Unpack(replay.Span).Restore();
        _ = await Assert.That(state.Pins(5)).IsTrue();
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, First.Digest);
        var abort = new RangeTransferRecord(Intent, new HandoffLogPosition(6, 3), RangeTransferStep.Abort, Freeze, 1, digest, Decision: new HandoffLogPosition(92, 12));
        Append(state, abort);
        _ = await Assert.That(state.Pins(6)).IsFalse();
        Reject(state, Second with { Position = new HandoffLogPosition(7, 3) });
        Reject(state, new RangeTransferRecord(Intent, new HandoffLogPosition(7, 3), RangeTransferStep.Seal, Freeze, 1, digest, Seal: new HandoffLogPosition(7, 3)));
        _ = await Assert.That(state.Latest(Intent.Attempt)).IsEqualTo(abort);
        _ = await Assert.That(state.Pins(7)).IsFalse();
    }

    /// <summary>A restored fence refuses the transferred prefix without disabling the rest of the owner.</summary>
    [Test]
    public async Task RecoveryNeedsMatchingStateAndBarrier()
    {
        var fence = new RangeTransferRecord(Intent, Freeze, RangeTransferStep.Freeze, Freeze, 0, ReplicaTargetStageDigest.Empty);
        var image = new RangeGroupImage(Cluster, Source, 1, Freeze, [Parent], [new RangeRejectionFloor(0, Parent.End, -1)], [], [fence.Encode()])
        {
            Grants = [new RangeGrantState("cache", 1, 10, 10, 10, 1, []), new RangeGrantState("other", 1, 10, 10, 10, 0, [])],
        };
        var changed = image with { Owned = [Parent with { Epoch = 2 }] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(changed, static input => input.Pack());
        var bytes = image.Pack();
        var applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance, Source.ToString("N"));
        applier.ResetTo(45);
        applier.RecoverRangePrefix(Cluster, 1, Freeze, bytes);
        var live = applier.RangePrefix!;
        _ = await Assert.That(live.Covers(Cluster, 45, 1, 10, "cache", "abc")).IsFalse();
        _ = await Assert.That(live.Covers(Cluster, 45, 1, 10, "other", "abc")).IsTrue();
        _ = await Assert.That(live.Covers(Cluster, 45, 1, 10, "unknown", "abc")).IsFalse();
        _ = await Assert.That(live.Covers(Cluster, 45, 1, 11, "other", "abc")).IsFalse();
        _ = await Assert.That(live.Covers(Cluster, 45, 2, 10, "other", "abc")).IsFalse();
        _ = await Assert.That(live.Covers(Cluster, 46, 1, 10, "other", "abc")).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((applier, bytes), static input => input.applier.RecoverRangePrefix(Target, 1, Freeze, input.bytes));
        _ = await Assert.That(applier.RangePrefix).IsNull();
        applier.RecoverRangePrefix(Cluster, 1, Freeze, bytes);
        applier.ResetTo(45);
        _ = await Assert.That(applier.RangePrefix).IsNull();
    }

    /// <summary>Configuration generation stays fixed across changes in Raft voter membership.</summary>
    [Test]
    public async Task ReplacedVotersRecoverAtVotingIndex()
    {
        var old = Snapshot();
        var image = RangeGroupImage.Unpack(old.RangeImage.Span) with { Configuration = 4, History = [] };
        var current = old with
        {
            VotingConfiguration = new ReplicaVotingRecord(4, 2, ["a", "b", "d"], new ReplicaVotingConfiguration(3, 7, 7)),
            RangeImage = image.Pack(),
        };
        const int limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;
        var file = new byte[GroupSnapshotStore.ComputePublishedLength(in current, limit)];
        GroupSnapshotStore.EncodePublished(file, in current);
        _ = await Assert.That(GroupSnapshotStore.TryDecodeRange(file, limit, Cluster, out var recovered, out _)).IsTrue();
        _ = await Assert.That(recovered.ConfigurationGeneration).IsEqualTo(1UL);
        _ = await Assert.That(recovered.VotingConfiguration!.Index).IsEqualTo(4UL);
        var stale = current with { RangeImage = old.RangeImage };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(stale, static input => GroupSnapshotStore.ComputePublishedLength(in input, limit));
    }

    /// <summary>Rejects format confusion, corrupted records and incomplete retry coverage.</summary>
    [Test]
    public async Task SnapshotRequiresExactCoverage()
    {
        var snapshot = Snapshot();
        const int limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;
        var file = new byte[GroupSnapshotStore.ComputePublishedLength(in snapshot, limit)];
        GroupSnapshotStore.EncodePublished(file, in snapshot);
        _ = await Assert.That(GroupSnapshotStore.TryDecodeRange(file, limit, Cluster, out _, out var version)).IsTrue();
        _ = await Assert.That(version).IsEqualTo(byte.CreateChecked(13));
        _ = await Assert.That(GroupSnapshotStore.TryDecodePublished(file, limit, out _)).IsFalse();
        _ = await Assert.That(GroupSnapshotStore.TryDecodeRange(file, limit, Source, out _, out _)).IsFalse();
        file[4] = 11;
        _ = await Assert.That(GroupSnapshotStore.TryDecodeRange(file, limit, Cluster, out _, out _)).IsFalse();
        _ = await Assert.That(GroupSnapshotStore.TryDecodePublished(file, limit, out _)).IsFalse();
        var image = RangeGroupImage.Unpack(snapshot.RangeImage.Span);
        var invalid = image with { Owned = [Parent with { Owner = Target }], Floors = [new RangeRejectionFloor(0, ulong.MaxValue, -1)] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static input => input.Pack());
        var missing = image with { Applied = Second.Position, History = [Second.Encode()] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(missing, static input => input.Pack());
        var frame = First.Encode();
        frame[5] = 9;
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(frame, static input => RangeTransferRecord.Decode(input));
    }

    /// <summary>Only the exact release can unpin the source or allow another overlapping attempt.</summary>
    [Test]
    public async Task SourceFenceSurvivesUntilExactRelease()
    {
        var replay = new RangeTransferReplay(Cluster, Source, 1);
        var fence = new RangeTransferRecord(Intent, Freeze, RangeTransferStep.Freeze, Freeze, 0, ReplicaTargetStageDigest.Empty);
        Append(replay, fence);
        var next = fence with { Position = new HandoffLogPosition(46, 10), Freeze = new HandoffLogPosition(46, 10), Identity = Intent with { Attempt = Guid.NewGuid() } };
        Reject(replay, next);
        _ = await Assert.That(replay.Pins(45)).IsTrue();
        Append(replay, fence with { Position = new HandoffLogPosition(46, 10), Step = RangeTransferStep.ReleaseFence, Decision = new HandoffLogPosition(82, 5) });
        _ = await Assert.That(replay.Pins(46)).IsFalse();
        Append(replay, next with { Position = new HandoffLogPosition(47, 10), Freeze = new HandoffLogPosition(47, 10) });
        _ = await Assert.That(replay.Pins(47)).IsTrue();
    }

    /// <summary>A valid non-range generation cannot authorize rollback to a mirrored range checkpoint.</summary>
    /// <param name="version">The foreign image format.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(6)]
    [Arguments(12)]
    public async Task WrongGenerationRejectsOlderMirror(int version, CancellationToken token)
    {
        using var directory = new TempDirectory("range-incompatible-mirror");
        var snapshot = Snapshot();
        var store = new GroupSnapshotStore(directory, snapshot.GroupId, rangeCluster: Cluster);
        await store.PublishAsync(snapshot, token);
        var pointerPath = GroupSnapshotFile.PointerPath(directory, snapshot.GroupId);
        var pointers = GroupSnapshotPointers.Read(pointerPath);
        var path = GroupSnapshotFile.SlotPath(directory, snapshot.GroupId, pointers[0].Slot);
        var mirror = GroupSnapshotFile.SlotPath(directory, snapshot.GroupId, pointers[1].Slot);
        var previous = await File.ReadAllBytesAsync(mirror, token);
        var metadata = await File.ReadAllBytesAsync(pointerPath, token);
        const int limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;
        _ = await Assert.That(GroupSnapshotStore.TryDecodeRange(previous, limit, Cluster, out _, out _)).IsTrue();

        var foreign = new GroupSnapshot(snapshot.GroupId, ReadOnlyMemory<byte>.Empty, 0, 1, 1, 1, [], DateTime.UnixEpoch);
        var bytes = new byte[GroupSnapshotStore.ComputePublishedLength(in foreign, limit)];
        GroupSnapshotStore.EncodePublished(bytes, in foreign);
        if (version == 12)
        {
            // Historical fixture only: zero routing keys, one ten-byte fence and two empty reserved fields.
            const int header = sizeof(uint) + sizeof(byte) + sizeof(int);
            var offset = bytes.Length - sizeof(uint);
            Array.Resize(ref bytes, bytes.Length + (4 * sizeof(int)) + 10);
            bytes[sizeof(uint)] = 12;
            bytes.AsSpan(offset).Clear();
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(offset + sizeof(int)), 10);
            var length = bytes.Length - header - sizeof(uint);
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(header - sizeof(int)), length);
            BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(header + length), Crc32C.Compute(bytes.AsSpan(header, length)));
        }

        _ = await Assert.That(int.CreateChecked(bytes[sizeof(uint)])).IsEqualTo(version);
        await File.WriteAllBytesAsync(path, bytes, token);

        var reopened = new GroupSnapshotStore(directory, snapshot.GroupId, rangeCluster: Cluster);
        var error = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(reopened.ReadPublishedAsync(token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(error.Message).Contains($"format version {version}", StringComparison.Ordinal);
        _ = await Assert.That(error.Message).Contains("range", StringComparison.Ordinal);
        var after = await File.ReadAllBytesAsync(path, token);
        var mirrored = await File.ReadAllBytesAsync(mirror, token);
        var pointersAfter = await File.ReadAllBytesAsync(pointerPath, token);
        _ = await Assert.That(after.AsSpan().SequenceEqual(bytes)).IsTrue();
        _ = await Assert.That(mirrored.AsSpan().SequenceEqual(previous)).IsTrue();
        _ = await Assert.That(pointersAfter.AsSpan().SequenceEqual(metadata)).IsTrue();
    }

    private static void Append(RangeTransferReplay replay, RangeTransferRecord record) => replay.Append(record.Encode(), record.Position);

    private static RangeTransferRecord Chunk(ulong index, int sequence, byte[] bytes) => new(
        Intent,
        new HandoffLogPosition(index, 2),
        RangeTransferStep.Chunk,
        Freeze,
        sequence,
        ReplicaTargetStageDigest.Hash(bytes),
        bytes);

    private static void Reject(RangeTransferReplay replay, RangeTransferRecord record)
    {
        var frame = record.Encode();
        try
        {
            replay.Append(frame, record.Position);
        }
        catch (InvalidDataException)
        {
            return;
        }

        throw new InvalidOperationException("Accepted an invalid committed suffix.");
    }

    private static async Task<(RangeTransferRecord Seal, RangeTransferRecord Activation, RangeTransferRecord Publish)> ReplayToPublicationAsync(RangeGroupImage image)
    {
        var replay = image.Restore();
        _ = await Assert.That(replay.Pins(1)).IsTrue();
        _ = await Assert.That(replay.Last).IsEqualTo(image.Applied);
        Reject(replay, Second with { Position = new HandoffLogPosition(4, 2) });
        Reject(replay, Second with { Position = new HandoffLogPosition(6, 1) });
        Reject(replay, Second with { Sequence = 2 });
        Reject(replay, Second with { Identity = Intent with { Attempt = Guid.NewGuid() }, Sequence = 0 });
        Append(replay, Second);
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, First.Digest), Second.Digest);
        var seal = new RangeTransferRecord(Intent, new HandoffLogPosition(7, 3), RangeTransferStep.Seal, Freeze, 2, digest, Seal: new HandoffLogPosition(7, 3));
        Reject(replay, seal with { Digest = First.Digest });
        Append(replay, seal);
        var activation = seal with { Step = RangeTransferStep.Activate, Position = new HandoffLogPosition(8, 3), Decision = new HandoffLogPosition(92, 12) };
        Reject(replay, activation with { Seal = new HandoffLogPosition(7, 2) });
        Append(replay, activation);
        _ = await Assert.That(replay.Pins(8)).IsTrue();
        var publish = activation with { Step = RangeTransferStep.Publish, Position = new HandoffLogPosition(9, 3), Publication = new HandoffLogPosition(93, 12) };
        Reject(replay, publish with { Decision = new HandoffLogPosition(91, 12) });
        Append(replay, publish);
        _ = await Assert.That(replay.Pins(9)).IsFalse();
        Reject(replay, Second with { Position = new HandoffLogPosition(10, 4) });
        return (seal, activation, publish);
    }

    private static GroupSnapshot Snapshot()
    {
        var image = new RangeGroupImage(Cluster, Target, 1, new HandoffLogPosition(5, 2), [], [], [], [First.Encode()]);
        return new GroupSnapshot(Target.ToString("N"), new byte[32], 1, 2, 5, 5, [], DateTime.UnixEpoch)
        {
            RangeImage = image.Pack(),
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
        };
    }
}
