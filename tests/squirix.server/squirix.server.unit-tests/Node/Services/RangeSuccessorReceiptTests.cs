using System;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range successor replay at the WAL and retry checkpoint boundaries. No simulated votes.</summary>
public sealed class RangeSuccessorReceiptTests
{
    private const string Operation = "00000000000a70008000000000000000";
    private static readonly Guid Cluster = Guid.NewGuid();
    private static readonly HandoffLogPosition Freeze = new(7, 2);
    private static readonly Guid Target = Guid.NewGuid();

    /// <summary>X17. Both seals precede either activation. A term change and two restores must preserve the intervening writes.</summary>
    /// <param name="reverse">Activate the high range first.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NeighborActivationKeepsLaterReceipts(bool reverse)
    {
        var low = "first";
        var high = "second";
        if (RangePartitioner.Hash(low) > RangePartitioner.Hash(high))
            (low, high) = (high, low);
        var split = RangePartitioner.Hash(high);
        var left = Seal(0, split, 1);
        var right = Seal(split, RangeBoundaryCodec.EndOfSpace, 2);
        var earlier = Activate(reverse ? right : left, 3, 1);
        var later = Activate(reverse ? left : right, 6, 2);
        var history = Empty(earlier.Position, [left.Encode(), right.Encode(), earlier.Encode()]);
        var initial = RangePayloadEffects.Import(history, earlier, Payload(earlier, Receipt(reverse ? high : low, Operation)));
        var changed = Receipt(reverse ? high : low, "00000000000b70008000000000000000") with { LogIndex = 4 };
        var unrelated = Receipt("other", "00000000000c70008000000000000000") with { LogIndex = 5 };
        var updated = initial with { Applied = new HandoffLogPosition(5, 1), Receipts = [.. initial.Receipts, changed, unrelated] };
        var next = RangeGroupImage.Unpack(updated.Pack());
        var applied = next with { Applied = later.Position, History = [.. next.History, later.Encode()] };
        var missing = Payload(later, Receipt(reverse ? low : high, "00000000000d70008000000000000000"));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (history, later, missing),
            static input => RangePayloadEffects.Import(input.history, input.later, input.missing));
        var successor = RangeGroupImage.Unpack(RangePayloadEffects.Import(applied, later, missing).Pack());
        _ = await Assert.That(successor.Receipts.Length).IsEqualTo(4);
        _ = await Assert.That(successor.Imports.Length).IsEqualTo(2);
        _ = await Assert.That(successor.Receipts[1].OperationId).IsEqualTo(changed.OperationId);
        _ = await Assert.That(successor.Receipts[2].OperationId).IsEqualTo(unrelated.OperationId);
        var replay = successor.Restore();
        _ = await Assert.That(replay.Latest(earlier.Identity.Attempt)!.Encode().AsSpan().SequenceEqual(earlier.Encode())).IsTrue();
        _ = await Assert.That(replay.Latest(later.Identity.Attempt)!.Encode().AsSpan().SequenceEqual(later.Encode())).IsTrue();
    }

    /// <summary>X13, X16, X22. An imported outcome survives restart and a later checkpoint rejects collected identities.</summary>
    /// <param name="effect">The original conditional mutation.</param>
    [Test]
    [Arguments("increment")]
    [Arguments("cas")]
    public async Task RecoveredOutcomeAndCollectedFloor(string effect)
    {
        var seal = Seal(0, RangeBoundaryCodec.EndOfSpace, 1);
        var activation = Activate(seal, 2, 2);
        var receipt = Receipt("counter", Operation) with { OperationFingerprint = Encoding.UTF8.GetBytes(effect) };
        var image = Empty(activation.Position, [seal.Encode(), activation.Encode()]);
        var payload = Payload(seal, in receipt);
        var restored = RangeGroupImage.Unpack(RangePayloadEffects.Import(image, activation, payload).Pack());
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var successor = new GroupIdempotencyState(4, TimeSpan.FromMinutes(1), clock);
        successor.RestoreFromSnapshot(restored.Receipts, DateTime.UnixEpoch, []);
        _ = await Assert.That(successor.Lookup("cache", Operation, receipt.OperationFingerprint.Span, out var saved)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(saved.OutcomePayload.Span.SequenceEqual("42"u8)).IsTrue();
        _ = await Assert.That(successor.Lookup("cache", Operation, "different"u8, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
        var conflict = payload with { Receipts = [receipt with { OperationFingerprint = Encoding.UTF8.GetBytes("different") }] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (restored, activation, conflict),
            static input => RangePayloadEffects.Import(input.restored, input.activation, input.conflict));

        clock.Advance(TimeSpan.FromMinutes(2));
        successor.Expire();
        var remaining = successor.ExportResolved(out _);
        _ = await Assert.That(remaining.Count).IsEqualTo(0);
        var checkpoint = RangeRetryCheckpoint.Pack([new RangeRejectionFloor(0, RangeBoundaryCodec.EndOfSpace, RangeRejectionFloor.IssuedAt(Operation))], remaining);
        _ = await Assert.That(RangeRetryCheckpoint.TryUnpack(checkpoint, out var floors, out var records)).IsTrue();
        _ = await Assert.That(records.Length).IsEqualTo(0);
        var hash = RangePartitioner.Hash("counter");
        _ = await Assert.That(RangeRejectionFloor.Allows(floors, hash, Operation)).IsFalse();
        _ = await Assert.That(RangeRejectionFloor.Allows(floors, hash, "00000000000b70008000000000000000")).IsTrue();
        _ = await Assert.That(ReplicaOperationWindow.CanStart(Operation, DateTimeOffset.UnixEpoch, floors[0].Issued)).IsFalse();
        _ = await Assert.That(RangeGroupImage.Matches(restored.Pack(), Target.ToString("N"), 2, 2, 2)).IsFalse();
    }

    private static RangeTransferRecord Activate(RangeTransferRecord seal, ulong index, ulong term) => seal with
    {
        Step = RangeTransferStep.Activate,
        Position = new HandoffLogPosition(index, term),
        Decision = new HandoffLogPosition(80 + index, 4),
    };

    private static RangeGroupImage Empty(HandoffLogPosition applied, ReadOnlyMemory<byte>[] history) => new(
        Cluster,
        Target,
        1,
        applied,
        [],
        [new RangeRejectionFloor(0, RangeBoundaryCodec.EndOfSpace, -1)],
        [],
        history)
    {
        Grants = [new RangeGrantState("cache", 1, 20, 2, 2, 1, [])],
    };

    private static RangeTransferPayloadResult Payload(RangeTransferRecord record, in GroupIdempotencyRecord receipt) => new(
        [receipt],
        [new RangeRejectionFloor(record.Identity.Start, record.Identity.End, 4)],
        [new RangeFreezeGrant("cache", 1, 20, 0)]);

    private static GroupIdempotencyRecord Receipt(string key, string operation) => new(
        "cache",
        operation,
        Encoding.UTF8.GetBytes("increment"),
        Encoding.UTF8.GetBytes("42"),
        GroupRecordKind.UserMutation,
        DateTime.UnixEpoch,
        DateTime.UnixEpoch,
        4,
        1)
    {
        RoutingKey = Encoding.UTF8.GetBytes(key),
    };

    private static RangeTransferRecord Seal(ulong start, UInt128 end, ulong index)
    {
        var parent = new RangeRoute(Guid.NewGuid(), start, end, Guid.NewGuid(), 1);
        var id = new RangeTransferIdentity(Cluster, Guid.NewGuid(), Guid.NewGuid(), parent, start, end, Target, 1, 1, null, null);
        return new RangeTransferRecord(
            id,
            new HandoffLogPosition(index, 1),
            RangeTransferStep.Seal,
            Freeze,
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(index, 1));
    }
}
