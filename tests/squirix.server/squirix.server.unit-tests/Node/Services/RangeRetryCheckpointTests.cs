using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises range retry history independently of live routing.</summary>
public sealed class RangeRetryCheckpointTests
{
    private const string Operation = "00000000000a70008000000000000000";
    private static readonly UInt128 End = (UInt128)1 << 64;

    /// <summary>AR34: measure the very same wire bytes for local writes and a multi-chunk imported receipt.</summary>
    [Test]
    public async Task ReservesReceiptBeforeLastChunk()
    {
        var first = Receipt();
        RangeRejectionFloor[] floors = [new(0, End, -1)];
        var packed = RangeRetryCheckpoint.Pack(floors, [first]);
        _ = await Assert.That(RangeRetryCheckpoint.PackWithinBudget(floors, [first], packed.Length - 1)).IsNull();
        _ = await Assert.That(RangeRetryCheckpoint.PackWithinBudget(floors, [first], packed.Length)).IsNotNull();
        var bytes = new byte[9 + packed.Length];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, 1);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(5), packed.Length);
        packed.CopyTo(bytes, 9);
        _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(bytes.AsSpan(0, bytes.Length - 4), out var pending)).IsTrue();
        var retained = RangeReceiptBudget.Of([first]);
        _ = await Assert.That(pending).IsEqualTo(retained);
        var batch = retained.Add(pending).Add(new RangeReceiptBudget(1, RangeRetryCheckpoint.Measure(in first)));
        _ = await Assert.That(batch.Fits(retained.Bytes * 3, 3)).IsTrue();
        _ = await Assert.That(batch.Fits((retained.Bytes * 3) - 1, 3)).IsFalse();
        _ = await Assert.That(batch.Fits(retained.Bytes * 3, 2)).IsFalse();
        _ = await Assert.That(retained.FitsImports(1, pending, 3)).IsTrue();
        _ = await Assert.That(retained.FitsImports(1, pending, 2)).IsFalse();
        _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(bytes.AsSpan(0, 9), out _)).IsFalse();
    }

    /// <summary>A split intersects an empty interval and merge retains distinct historical fences.</summary>
    [Test]
    public async Task GeometryPreservesRejectionBounds()
    {
        RangeRejectionFloor[] original = [new(0, 100, 10), new(100, End, -1)];
        RangeRejectionFloor[] merged = [.. RangeRejectionFloor.Slice(original, 0, 200), .. RangeRejectionFloor.Slice(original, 200, End)];
        var bytes = RangeRetryCheckpoint.Pack(merged, [Receipt()]);
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes, out var floors, out var records)).IsTrue();
        _ = await Assert.That(floors.AsSpan().SequenceEqual(merged)).IsTrue();
        _ = await Assert.That(RangeRejectionFloor.Covers(floors, 0, End)).IsTrue();
        _ = await Assert.That(RangeRejectionFloor.Allows(floors, 99, Operation)).IsFalse();
        _ = await Assert.That(RangeRejectionFloor.Allows(floors, 100, Operation)).IsTrue();
        _ = await Assert.That(RangeRejectionFloor.Allows(floors, ulong.MaxValue, Operation)).IsTrue();
        _ = await Assert.That(records.Length).IsEqualTo(1);
        _ = await Assert.That(records[0].OperationId).IsEqualTo(Operation);
        _ = await Assert.That(records[0].OperationFingerprint.Span.SequenceEqual("both-keys"u8)).IsTrue();
        _ = await Assert.That(records[0].OutcomePayload.Span.SequenceEqual("deleted"u8)).IsTrue();
        _ = await Assert.That(records[0].RoutingKey.Span.SequenceEqual("first"u8)).IsTrue();
        _ = await Assert.That(RangeRetryCheckpoint.Pack(floors, records).AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>Rejects gaps when projecting a descriptor, overlaps, unresolved or repeated operation identities.</summary>
    [Test]
    public async Task AmbiguousHistoryBlocksReplay()
    {
        RangeRejectionFloor[] gap = [new(0, 1, 0), new(2, End, 1)];
        _ = await Assert.That(RangeRejectionFloor.Allows(gap, 1, Operation)).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(gap, static input => RangeRejectionFloor.Slice(input, 0, End));
        _ = await Assert.That(static () => RangeRetryCheckpoint.Pack([new RangeRejectionFloor(0, 2, 0), new RangeRejectionFloor(1, End, 1)], [])).Throws<InvalidDataException>();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(gap, static input => RangeRetryCheckpoint.Pack(input, [Receipt(), Receipt()]));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(gap, static input => RangeRetryCheckpoint.Pack(input, [Receipt() with { ResolvedUtc = null }]));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(gap, static input => RangeRetryCheckpoint.Pack(input, [Receipt() with { RoutingKey = new byte[] { 0xff } }]));
    }

    /// <summary>Truncation never exposes just the rejection floors or an incomplete set of receipts.</summary>
    [Test]
    public async Task CorruptSectionsFailAtomically()
    {
        var bytes = RangeRetryCheckpoint.Pack([new RangeRejectionFloor(0, End, 5)], [Receipt()]);
        for (var length = 0; length < bytes.Length; length++)
        {
            _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes.AsSpan(0, length), out var floors, out var records)).IsFalse();
            _ = await Assert.That(floors.Length + records.Length).IsEqualTo(0);
        }

        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack([.. bytes, 1], out _, out _)).IsFalse();
        bytes[0]++;
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes, out _, out _)).IsFalse();
    }

    /// <summary>A floor table larger than a transport chunk leaves a complete reservation in the first chunk.</summary>
    /// <param name="withReceipt">Whether to include a retained receipt.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReservesAcrossFourteenThousandIntervals(bool withReceipt)
    {
        var floors = ManyFloors();
        GroupIdempotencyRecord[] receipts = withReceipt ? [Receipt()] : [];
        var bytes = RangeRetryCheckpoint.Pack(floors, receipts);
        _ = await Assert.That(bytes[0]).IsEqualTo(byte.CreateChecked(2));
        _ = await Assert.That(bytes.Length).IsGreaterThan(HandoffFields.ImageChunkBytes);
        var first = new byte[HandoffFields.ImageChunkBytes];
        BinaryPrimitives.WriteInt32LittleEndian(first, 1);
        BinaryPrimitives.WriteInt32LittleEndian(first.AsSpan(5), bytes.Length);
        bytes.AsSpan(0, first.Length - 9).CopyTo(first.AsSpan(9));
        _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(first, out var reservation)).IsTrue();
        _ = await Assert.That(reservation).IsEqualTo(RangeReceiptBudget.Of(receipts));
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes, out var restored, out var saved)).IsTrue();
        _ = await Assert.That(restored.AsSpan().SequenceEqual(floors)).IsTrue();
        _ = await Assert.That(saved.Length).IsEqualTo(receipts.Length);
    }

    /// <summary>Both body sizes and record counts must agree with the decoded data, even when total length is unchanged.</summary>
    [Test]
    public async Task HeaderMustDescribeExactSections()
    {
        var original = RangeRetryCheckpoint.Pack([new RangeRejectionFloor(0, 1, 10), new RangeRejectionFloor(1, End, 20)], [Receipt()]);
        foreach (var field in new[] { 1, 5, 9, 13 })
            foreach (var delta in new[] { -1, 1 })
            {
                var bytes = new byte[original.Length];
                original.CopyTo(bytes, 0);
                BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(field), BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(field)) + delta);
                _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes, out var floors, out var records)).IsFalse();
                _ = await Assert.That(floors.Length + records.Length).IsEqualTo(0);
            }

        original[5]++;
        original[13]--;
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(original, out _, out _)).IsFalse();
    }

    /// <summary>The new leader verifies the actual receipts before seal and never reads the value-only suffix.</summary>
    /// <param name="understate">Whether to understate the recorded size.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ValidatePinnedReceiptPrefixAfterElection(bool understate, CancellationToken token)
    {
        var id = CreateTransfer();
        var cut = new HandoffLogPosition(8, 3);
        var freeze = new RangeTransferRecord(id, cut, RangeTransferStep.Freeze, cut, 0, ReplicaTargetStageDigest.Empty);
        var fence = freeze.Encode();
        var metadata = RangeRetryCheckpoint.Pack(ManyFloors(), [Receipt(), Receipt() with { OperationId = "00000000000b70008000000000000000" }]);
        if (understate)
            BinaryPrimitives.WriteInt32LittleEndian(metadata.AsSpan(9), 1);

        var bytes = new byte[(2 * HandoffFields.ImageChunkBytes) + 1];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, fence.Length);
        fence.CopyTo(bytes, 4);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(4 + fence.Length), metadata.Length);
        metadata.CopyTo(bytes, 8 + fence.Length);
        var replay = new RangeTransferReplay(id.Cluster, id.Target, 1);
        var entries = new Dictionary<ulong, FollowerLogEntry>();
        var digest = ReplicaTargetStageDigest.Empty;
        for (var i = 0; i < 3; i++)
        {
            var offset = i * HandoffFields.ImageChunkBytes;
            var chunk = bytes.AsMemory(offset, Math.Min(bytes.Length - offset, HandoffFields.ImageChunkBytes));
            var stamp = new HandoffLogPosition(i == 0 ? 41UL : ulong.CreateChecked(42 + i), i == 0 ? 2UL : 3UL);
            var record = new RangeTransferRecord(id, stamp, RangeTransferStep.Chunk, cut, i, ReplicaTargetStageDigest.Hash(chunk.Span), chunk);
            var entry = new FollowerLogEntry(stamp.Index, stamp.Term, record.Encode());
            entries.Add(stamp.Index, entry);
            replay.Append(entry.PayloadSpan, stamp);
            if (i == 0)
            {
                _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(chunk.Span, out var budget)).IsTrue();
                replay.ReserveReceipts(id.Attempt, budget);
                replay = replay.Fork();
                entries.Add(42, new FollowerLogEntry(42, 3, new byte[] { 0 }));
                replay.CompletePrefix(new HandoffLogPosition(42, 3));
            }

            digest = ReplicaTargetStageDigest.Extend(digest, record.Digest);
        }

        var seal = new RangeTransferRecord(id, new HandoffLogPosition(45, 3), RangeTransferStep.Seal, cut, 3, digest, Seal: new HandoffLogPosition(45, 3));
        var reads = 0;
        _ = await Assert.That(await RangeParticipantStage.VerifyReceiptsAsync(replay, seal, ReadAsync, token)).IsEqualTo(!understate);
        _ = await Assert.That(reads).IsEqualTo(3);
        return;

        Task<FollowerLogEntriesRead> ReadAsync(ulong index, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            if (index != ulong.CreateChecked(41 + reads++) || index > 43)
                RejectUnexpectedRead();

            return Task.FromResult(new FollowerLogEntriesRead(true, index - 1, index == 43 ? 3UL : 2UL, 44, 44, [entries[index]]));
        }
    }

    private static void RejectUnexpectedRead() =>
        throw new InvalidOperationException("The seal must read only the retry prefix.");

    private static RangeTransferIdentity CreateTransfer() =>
        new(
            Guid.NewGuid(),
            Guid.NewGuid(),
            Guid.NewGuid(),
            new RangeRoute(Guid.NewGuid(), 0, End, Guid.NewGuid(), 1),
            0,
            End,
            Guid.NewGuid(),
            1,
            1,
            null,
            null);

    private static RangeRejectionFloor[] ManyFloors()
    {
        var floors = new RangeRejectionFloor[14_000];
        for (var i = 0; i < floors.Length; i++)
            floors[i] = new RangeRejectionFloor(ulong.CreateChecked(i), i == floors.Length - 1 ? End : ulong.CreateChecked(i + 1), i);
        return floors;
    }

    private static GroupIdempotencyRecord Receipt() =>
        new(
            "scope",
            Operation,
            System.Text.Encoding.UTF8.GetBytes("both-keys"),
            System.Text.Encoding.UTF8.GetBytes("deleted"),
            GroupRecordKind.UserMutation,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            4,
            2)
        { RoutingKey = System.Text.Encoding.UTF8.GetBytes("first") };
}
