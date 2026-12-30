using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>An unreserved read produces a bounded tuple cursor, never a proof of activation or emptiness.</summary>
public sealed class RangePlanPeerTests
{
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);

    private static readonly RangeTransferIdentity Interval = new(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), Parent, 0, Parent.End, Guid.NewGuid(), 1, 1, null, null);

    /// <summary>A suffix request retains both the exact parent and the separate transfer boundary over the wire.</summary>
    [Test]
    public async Task PreservesSuffixBoundary()
    {
        var suffix = Interval with { Start = 1UL << 63 };
        var received = Wire(Frame(suffix));
        _ = await Assert.That(received.IsRequest()).IsTrue();
        _ = await Assert.That(received.Identity).IsEqualTo(suffix);
        _ = await Assert.That(Wire(Frame(Interval)).Identity).IsEqualTo(Interval);
        var truncated = Frame(suffix with { End = suffix.End - 1 });
        _ = await Assert.That(truncated.IsRequest()).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(truncated, static frame => Wire(frame));
        _ = await Assert.That(Frame(Interval with { Start = 1, After = HandoffBoundary.FromKey("a", "shared"u8) }).IsRequest()).IsFalse();
    }

    /// <summary>Wrong group, recycled attempt, backwards cursor and forged budgets cannot advance the reservation.</summary>
    [Test]
    public async Task RejectsInvalidPlanFrames()
    {
        var after = HandoffBoundary.FromKey("b", "shared"u8);
        var id = Interval with { After = after };
        var request = Frame(id);
        _ = await Assert.That(Frame(id, group: id.Target).IsRequest()).IsFalse();
        _ = await Assert.That(Frame(id, keys: 0).IsRequest()).IsFalse();
        _ = await Assert.That(Frame(Interval with { Through = after }).IsRequest()).IsFalse();
        _ = await Assert.That(Frame(id, keys: HandoffFields.MaximumPlannedKeys + 1).IsRequest()).IsFalse();
        await RejectAsync(Frame(id, 1, after, 1, 3));
        await RejectAsync(Frame(id, 1, HandoffBoundary.FromKey("a", "shared"u8), 1, 3));
        await RejectAsync(Frame(id with { Attempt = Guid.NewGuid() }, 1, null, 1, 10));
        await RejectAsync(Frame(id, 1, null, 1, 3, 2));
        await RejectAsync(Frame(id, 1, null, 2, 3));
        await RejectAsync(Frame(id, 0, null, 1, 3));
        await RejectAsync(Frame(id, 1, null, 0, 3));
        await RejectAsync(Frame(id, 1, null, 1, 10, group: id.Target));
        return;

        async Task RejectAsync(RangePeerFrame reply)
        {
            _ = NodeExceptionAssert.For<ServerCallException>().Throws((request, reply), static input => CatalogHandoffPeerClient.Planned(input.request, input.reply));
        }
    }

    /// <summary>A receipt without a physical key must sort before the neighboring cache entry with the same hash.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RoundTripAndContinueAfterReceipt(CancellationToken token)
    {
        using var root = new TempDirectory("range-plan");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var key = new CacheKey("b", "shared");
        inventory.Set(new SlotKey(key.Namespace, key.Key), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("value")).WithReplicaOrigin(new ReplicaEntryOrigin(Parent.Owner, 5));
        await harness.Cache.SetEntryAsync(NewOperationId(), key, entry, null, (true, null), token);
        var receipt = new GroupIdempotencyRecord(
            "a",
            "00000000000a70008000000000000000",
            Encoding.UTF8.GetBytes("identity"),
            Encoding.UTF8.GetBytes("gone"),
            GroupRecordKind.Expiration,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            4,
            1)
        {
            RoutingKey = Encoding.UTF8.GetBytes("shared"),
        };
        var image = new RangeGroupImage(Interval.Cluster, Parent.Owner, 1, new HandoffLogPosition(5, 1), [Parent], [new RangeRejectionFloor(0, Parent.End, -1)], [receipt], []);
        var request = Wire(Frame(Interval));
        _ = await Assert.That(request.IsRequest()).IsTrue();
        var page = await payload.PlanBatchAsync(request.Identity, image, request.MaximumKeys, request.ByteBudget, token);
        var reply = Wire(Frame(Interval, 1, page.Through, page.Count, page.Bytes));
        _ = await Assert.That(reply.IsRequest()).IsFalse();
        var first = CatalogHandoffPeerClient.Planned(request, reply);
        _ = await Assert.That(first).IsEqualTo(page);
        _ = await Assert.That(first.Through).IsEqualTo(HandoffBoundary.FromKey("a", "shared"u8));
        _ = await Assert.That(first.More).IsTrue();
        var next = Wire(Frame(Interval with { After = first.Through }));
        var last = await payload.PlanBatchAsync(next.Identity, image, next.MaximumKeys, next.ByteBudget, token);
        _ = await Assert.That(last.Count).IsEqualTo(1);
        _ = await Assert.That(last.More).IsFalse();
        _ = await Assert.That(last.Through).IsNull();
        _ = await Assert.That(CatalogHandoffPeerClient.Planned(next, Wire(Frame(next.Identity, 2, null, 1, last.Bytes)))).IsEqualTo(last);

        _ = await Assert.That(PlanInvalidBatchAsync()).Throws<ServerCallException>();
        return;

        async Task PlanInvalidBatchAsync()
        {
            _ = await payload.PlanBatchAsync(next.Identity, image with { Applied = new HandoffLogPosition(4, 1) }, 1, next.ByteBudget, token);
        }
    }

    private static RangePeerFrame Frame(
        RangeTransferIdentity id,
        ulong term = 0,
        HandoffBoundary? through = null,
        int count = 0,
        long bytes = 0,
        int keys = 1,
        Guid? group = null) => new()
        {
            Action = RangePeerAction.Plan,
            Group = group ?? id.Parent.Owner,
            Identity = id,
            MaximumKeys = keys,
            ByteBudget = HandoffFields.ImageChunkBytes,
            Term = term,
            Through = through,
            PlannedKeys = count,
            Length = bytes,
        };

    private static RangePeerFrame Wire(RangePeerFrame frame) => RangePeerFrame.Parser.ParseFrom(frame.ToByteArray());
}
