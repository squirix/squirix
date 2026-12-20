using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Exercises range retry history independently of live routing.</summary>
public sealed class RangeRetryCheckpointTests
{
    private const string Operation = "00000000000a70008000000000000000";
    private static readonly UInt128 End = (UInt128)1 << 64;

    /// <summary>AR34: measure the very same wire bytes for local writes and a multi-chunk imported receipt.</summary>
    [Test]
    public async Task ReservesCompleteReceiptBeforeReadingItsLastChunk()
    {
        var first = Receipt();
        RangeRejectionFloor[] floors = [new(0, End, -1)];
        var packed = RangeRetryCheckpoint.Pack(floors, [first]);
        _ = await Assert.That(RangeRetryCheckpoint.TryPack(floors, [first], packed.Length - 1)).IsNull();
        _ = await Assert.That(RangeRetryCheckpoint.TryPack(floors, [first], packed.Length)).IsNotNull();
        var bytes = new byte[9 + packed.Length];
        BinaryPrimitives.WriteInt32LittleEndian(bytes, 1);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(5), packed.Length);
        packed.CopyTo(bytes, 9);
        _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(bytes.AsSpan(0, bytes.Length - 4), out var pending)).IsTrue();
        var retained = RangeReceiptBudget.Of([first]);
        _ = await Assert.That(pending).IsEqualTo(retained);
        var batch = retained.Add(pending).Add(new(1, RangeRetryCheckpoint.Measure(in first)));
        _ = await Assert.That(batch.Fits(retained.Bytes * 3, 3)).IsTrue();
        _ = await Assert.That(batch.Fits((retained.Bytes * 3) - 1, 3)).IsFalse();
        _ = await Assert.That(batch.Fits(retained.Bytes * 3, 2)).IsFalse();
        _ = await Assert.That(retained.FitsImports(1, pending, maximum: 3)).IsTrue();
        _ = await Assert.That(retained.FitsImports(1, pending, maximum: 2)).IsFalse();
        _ = await Assert.That(RangeRetryCheckpoint.TryMeasureImport(bytes.AsSpan(0, 9), out _)).IsFalse();
    }

    /// <summary>A split intersects an empty interval and merge retains distinct historical fences.</summary>
    [Test]
    public async Task SplitAndMergePreserveIndependentRejection()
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
    public async Task MissingOrAmbiguousHistoryCannotAuthorizeReplay()
    {
        RangeRejectionFloor[] gap = [new(0, 1, 0), new(2, End, 1)];
        _ = await Assert.That(RangeRejectionFloor.Allows(gap, 1, Operation)).IsFalse();
        _ = await Assert.That(() => RangeRejectionFloor.Slice(gap, 0, End)).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeRetryCheckpoint.Pack([new(0, 2, 0), new(1, End, 1)], [])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeRetryCheckpoint.Pack(gap, [Receipt(), Receipt()])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeRetryCheckpoint.Pack(gap, [Receipt() with { ResolvedUtc = null }])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeRetryCheckpoint.Pack(gap, [Receipt() with { RoutingKey = new byte[] { 0xff } }])).Throws<InvalidDataException>();
    }

    /// <summary>Truncation never exposes just the rejection floors or an incomplete set of receipts.</summary>
    [Test]
    public async Task CorruptSectionsFailAtomically()
    {
        var bytes = RangeRetryCheckpoint.Pack([new(0, End, 5)], [Receipt()]);
        for (int length = 0; length < bytes.Length; length++)
        {
            _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes.AsSpan(0, length), out var floors, out var records)).IsFalse();
            _ = await Assert.That(floors.Length + records.Length).IsEqualTo(0);
        }

        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack([.. bytes, 1], out _, out _)).IsFalse();
        bytes[0]++;
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(bytes, out _, out _)).IsFalse();
    }

    private static GroupIdempotencyRecord Receipt() =>
        new("scope", Operation, "both-keys"u8.ToArray(), "deleted"u8.ToArray(), GroupRecordKind.UserMutation,
            DateTime.UnixEpoch, DateTime.UnixEpoch, 4, 2) { RoutingKey = "first"u8.ToArray() };
}
