using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range planning and exact absence across the Acorin index and retained state.</summary>
public sealed class RangeBatchFrontierTests
{
    private static readonly Guid Source = Guid.NewGuid();
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeTransferIdentity Interval = new(
        Guid.NewGuid(),
        Guid.NewGuid(),
        Guid.NewGuid(),
        Parent,
        0,
        Parent.End,
        Guid.NewGuid(),
        1,
        1,
        null,
        null);

    private static readonly HandoffLogPosition FreezeStamp = new(7, 2);
    private static readonly RangeTransferRecord Freeze = new(
        Interval,
        FreezeStamp,
        RangeTransferStep.Freeze,
        FreezeStamp,
        0,
        ReplicaTargetStageDigest.Empty);

    /// <summary>A receipt-only tuple leads the page. A duplicate value and receipt count as one tuple.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ResumesAfterExactTuple(CancellationToken token)
    {
        var cache = new NodeCache<int>(TimeProvider.System, null, (null, true));
        cache.Set(new SlotKey("b", "same"), new SlotEntry<int>(1), token);
        cache.Set(new SlotKey("c", "same"), new SlotEntry<int>(2), token);
        var receipts = new[] { Receipt("b"), Receipt("a") };
        var first = await RangeBatchFrontier.PlanAsync(cache.RangeKeys(), Interval, receipts, static _ => 1, token, 1);
        _ = await Assert.That(first.More).IsTrue();
        _ = await Assert.That(first.Through).IsEqualTo(HandoffBoundary.FromKey("a", "same"u8));
        var second = await RangeBatchFrontier.PlanAsync(
            cache.RangeKeys(),
            Interval with { After = first.Through },
            receipts,
            static _ => HandoffFields.ImageChunkBytes + 1,
            token,
            2,
            HandoffFields.ImageChunkBytes);
        _ = await Assert.That(second.Count).IsEqualTo(1);
        _ = await Assert.That(second.Bytes).IsGreaterThan(long.CreateChecked(HandoffFields.ImageChunkBytes));
        _ = await Assert.That(second.Through).IsEqualTo(HandoffBoundary.FromKey("b", "same"u8));
        var last = await RangeBatchFrontier.PlanAsync(
            cache.RangeKeys(),
            Interval with { After = second.Through },
            receipts,
            static _ => 1,
            token,
            1);
        _ = await Assert.That(last.More).IsFalse();
        _ = await Assert.That(last.Count).IsEqualTo(1);
        _ = await Assert.That(last.Through).IsNull();
    }

    /// <summary>Partition hash, then the exact UTF-8 namespace and key, determines the cursor.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task HashPrecedesNamespace(CancellationToken token)
    {
        var cache = new NodeCache<int>(TimeProvider.System, null, (null, true));
        var (left, right) = RangePartitioner.Hash("left") < RangePartitioner.Hash("right") ? ("left", "right") : ("right", "left");
        cache.Set(new SlotKey("z", left), new SlotEntry<int>(1), token);
        cache.Set(new SlotKey("a", right), new SlotEntry<int>(1), token);
        var first = await RangeBatchFrontier.PlanAsync(cache.RangeKeys(), Interval, [], static _ => 1, token, 1);
        _ = await Assert.That(first.Through).IsEqualTo(HandoffBoundary.FromKey("z", Encoding.UTF8.GetBytes(left)));
        var tail = await RangeBatchFrontier.PlanAsync(cache.RangeKeys(), Interval with { After = first.Through }, [], static _ => 1, token);
        _ = await Assert.That(tail.Count).IsEqualTo(1);
    }

    /// <summary>A missing source value cannot hide a retained outcome, incomplete rebuild or unsettled operation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task EmptyRequiresExactPinAndNoMetadata(CancellationToken token)
    {
        var cache = new NodeCache<int>(TimeProvider.System, null, (null, true));
        var image = new RangeGroupImage(Interval.Cluster, Source, 1, FreezeStamp, [Parent], [new RangeRejectionFloor(0, Parent.End, -1)], [], [Freeze.Encode()]);
        var status = new FollowerLogStatus(
            Source.ToString("N"),
            default,
            1,
            2,
            "a",
            7,
            2,
            7,
            7,
            FollowerLogReadiness.Ready,
            GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
        };
        var valid = new RangeBatchPin(image, status, FreezeStamp, true, false);
        _ = await Assert.That(await CheckAsync(valid)).IsTrue();
        _ = await Assert.That(await CheckAsync(valid with { InventoryThrough = new HandoffLogPosition(6, 2) })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { Status = status with { CommitIndex = 6 } })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { Status = status with { LastAppliedIndex = 6 } })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { HasPendingEffects = true })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { OutcomesRebuilt = false })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { Image = image with { History = [] } })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { Image = image with { Receipts = [Receipt("a")] } })).IsFalse();
        _ = await Assert.That(await CheckAsync(valid with { Image = image with { Floors = [new RangeRejectionFloor(0, Parent.End, 12)] } })).IsFalse();
        _ = await Assert.That(await RangeBatchFrontier.CanSealEmptyAsync(cache.RangeKeys(), Freeze, () => valid with { }, token)).IsFalse();
        cache.Set(new SlotKey("a", "same"), new SlotEntry<int>(1), token);
        _ = await Assert.That(await CheckAsync(valid)).IsFalse();
        return;

        Task<bool> CheckAsync(RangeBatchPin pin)
        {
            return RangeBatchFrontier.CanSealEmptyAsync(cache.RangeKeys(), Freeze, () => pin, token);
        }
    }

    private static GroupIdempotencyRecord Receipt(string cache) =>
        new(
            cache,
            "00000000000a70008000000000000000",
            Encoding.UTF8.GetBytes("identity"),
            Encoding.UTF8.GetBytes("removed"),
            GroupRecordKind.UserMutation,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            4,
            1)
        {
            RoutingKey = Encoding.UTF8.GetBytes("same"),
        };
}
