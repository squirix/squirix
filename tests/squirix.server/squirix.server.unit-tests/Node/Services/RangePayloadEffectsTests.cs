using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks exact ownership of receipts and rejection history when a batch ends inside a hash collision.</summary>
public sealed class RangePayloadEffectsTests
{
    private static readonly Guid Source = Guid.NewGuid();
    private static readonly Guid Target = Guid.NewGuid();
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeTransferIdentity Interval = new(
        Guid.NewGuid(),
        Guid.NewGuid(),
        Guid.NewGuid(),
        Parent,
        0,
        Parent.End,
        Target,
        1,
        1,
        null,
        HandoffBoundary.FromKey("a", "same"u8));

    private static readonly HandoffLogPosition Freeze = new(7, 2);

    /// <summary>A duplicate activation preserves the original import and untouched suffix, with no transfer of namespace credits.</summary>
    [Test]
    public async Task ImportProtectsAdjacentRange()
    {
        var seal = new RangeTransferRecord(
            Interval,
            new HandoffLogPosition(1, 1),
            RangeTransferStep.Seal,
            Freeze,
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(1, 1));
        var activation = seal with { Position = new HandoffLogPosition(2, 1), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(80, 4) };
        var image = new RangeGroupImage(
            Interval.Cluster,
            Target,
            1,
            activation.Position,
            [],
            [new RangeRejectionFloor(0, Parent.End, -1)],
            [],
            [seal.Encode(), activation.Encode()])
        {
            Grants = [new RangeGrantState("a", 1, 20, 2, 2, 1, [])],
        };
        var payload = new RangeTransferPayloadResult(
            [Receipt("a")],
            [new RangeRejectionFloor(0, 1, 3), new RangeRejectionFloor(1, Parent.End, 7)],
            [new RangeFreezeGrant("a", 1, 20, 0)]);
        var imported = RangePayloadEffects.Import(image, activation, payload);
        var live = image with { History = [] };
        var wal = image.Restore();
        _ = await Assert.That(RangePayloadEffects.Import(live, activation, payload, wal).Imports[0]).IsEqualTo(imported.Imports[0]);
        wal.CompletePrefix(new HandoffLogPosition(3, 1));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((live, activation, payload, wal), static input => RangePayloadEffects.Import(input.live, input.activation, input.payload, input.wal));
        var restored = RangeGroupImage.Unpack(imported.Pack());
        var replay = RangePayloadEffects.Import(restored, activation, payload);
        _ = await Assert.That(replay.Receipts.Length).IsEqualTo(1);
        _ = await Assert.That(replay.Imports[0].Activation).IsEqualTo(activation.Position);
        _ = await Assert.That(replay.Grants[0]).IsEqualTo(restored.Grants[0]);
        _ = await Assert.That(replay.Grants[0].Effective).IsEqualTo(2);
        _ = await Assert.That(replay.Floors.Length).IsEqualTo(3);
        _ = await Assert.That(replay.Floors[0].Issued).IsEqualTo(3L);
        _ = await Assert.That(replay.Floors[1].Issued).IsEqualTo(7L);
        _ = await Assert.That(replay.Floors[2].Start).IsEqualTo(RangePartitioner.Hash("same") + 1);
        _ = await Assert.That(replay.Floors[2].Issued).IsEqualTo(-1L);
        var conflict = Receipt("a") with { OutcomePayload = System.Text.Encoding.UTF8.GetBytes("changed") };
        await RejectAsync(payload with { Receipts = [conflict] });
        await RejectAsync(payload with { Receipts = [Receipt("b")] });
        await RejectAsync(payload with { Floors = [new RangeRejectionFloor(0, Parent.End, 5)] });
        await RejectAsync(payload with { SourceGrants = [] });
        await RejectAsync(payload with { SourceGrants = [payload.SourceGrants[0] with { Capacity = 21 }] });
        return;

        async Task RejectAsync(RangeTransferPayloadResult invalid)
        {
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((restored, activation, invalid), static input => RangePayloadEffects.Import(input.restored, input.activation, input.invalid));
        }
    }

    /// <summary>Retirement only drops pre-freeze receipts for moved tuples and leaves newer records and floors intact.</summary>
    [Test]
    public async Task RetireUsesSourceCutAndTuple()
    {
        var fence = new RangeTransferRecord(Interval, Freeze, RangeTransferStep.Freeze, Freeze, 0, ReplicaTargetStageDigest.Empty);
        var retire = fence with
        {
            Step = RangeTransferStep.Retire,
            Position = new HandoffLogPosition(10, 2),
            Seal = new HandoffLogPosition(1, 1),
            Decision = new HandoffLogPosition(80, 4),
            Publication = new HandoffLogPosition(85, 4),
        };
        var returned = Receipt("a") with { LogIndex = 9, Term = 2, OperationId = "00000000000b70008000000000000000" };
        var source = new RangeGroupImage(
            Interval.Cluster,
            Source,
            1,
            retire.Position,
            [Parent],
            [new RangeRejectionFloor(0, Parent.End, 4)],
            [Receipt("a"), Receipt("b"), returned],
            [fence.Encode(), retire.Encode()]);
        var retired = RangeGroupImage.Unpack(RangePayloadEffects.Retire(source, retire).Pack());
        var replay = RangePayloadEffects.Retire(source with { History = [] }, retire, source.Restore());
        _ = await Assert.That(replay.Receipts.Length).IsEqualTo(retired.Receipts.Length);
        _ = await Assert.That(retired.Receipts.Length).IsEqualTo(2);
        _ = await Assert.That(retired.Receipts[0].OperationScope).IsEqualTo("b");
        _ = await Assert.That(retired.Receipts[1].LogIndex).IsEqualTo(9UL);
        _ = await Assert.That(retired.Floors[0].Issued).IsEqualTo(4L);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((source, retire), static input => RangePayloadEffects.Retire(input.source, input.retire with { Freeze = new HandoffLogPosition(8, 2) }));
    }

    private static GroupIdempotencyRecord Receipt(string cache) =>
        new(
            cache,
            "00000000000a70008000000000000000",
            System.Text.Encoding.UTF8.GetBytes("identity"),
            System.Text.Encoding.UTF8.GetBytes("removed"),
            GroupRecordKind.UserMutation,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            4,
            1)
        {
            RoutingKey = System.Text.Encoding.UTF8.GetBytes("same"),
        };
}
