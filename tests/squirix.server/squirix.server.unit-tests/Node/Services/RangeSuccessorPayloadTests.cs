using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range payload checks across a stale speculative image, activation, return and delayed cleanup.</summary>
public sealed class RangeSuccessorPayloadTests
{
    /// <summary>X12, X15, X23. The final inventory and durable expiration receipt outrank an old pre-copy.</summary>
    /// <param name="ahead">Whether the successor clock is ahead of its peers.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task LateRetireSparesRecreatedKey(bool ahead, CancellationToken token)
    {
        using var root = new TempDirectory("range-successor");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var source = Guid.NewGuid();
        var target = Guid.NewGuid();
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, source, 1);
        var id = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, target, 1, 1, null, null);
        var position = new HandoffLogPosition(7, 2);
        var freeze = new RangeTransferRecord(id, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
        var removed = new CacheKey("cache", "expired");
        var kept = new CacheKey("cache", "renewed");
        var deadline = harness.Clock.GetUtcNow().UtcDateTime.AddHours(1);
        await PutAsync(removed, new ReplicaEntryOrigin(source, 1), deadline);
        await PutAsync(kept, new ReplicaEntryOrigin(source, 2), deadline.AddHours(1));
        var speculative = await payload.PrepareAsync(id, new HandoffLogPosition(3, 1), token);
        _ = await Assert.That(speculative).IsNotNull();

        // The source no longer enumerates the expired key. The physical cache still holds the old target copy.
        _ = await Assert.That(inventory.Remove(new SlotKey(removed.Namespace, removed.Key), token)).IsTrue();
        await PutAsync(kept, new ReplicaEntryOrigin(source, 5), deadline);
        var pin = ExpirationPin(freeze);
        await using var stream = new MemoryStream();
        var length = await payload.ExportAsync(freeze, () => pin, stream, token, speculative);
        stream.Position = 0;
        var manifest = await RangeTransferChunks.SendAsync(freeze, stream, length, static (_, _, _, _) => ValueTask.CompletedTask, token);
        var activate = new RangeTransferRecord(
            id,
            new HandoffLogPosition(3, 3),
            RangeTransferStep.Activate,
            position,
            manifest.Count,
            manifest.Digest,
            Seal: new HandoffLogPosition(2, 2),
            Decision: new HandoffLogPosition(16, 3));
        await PutAsync(removed, new ReplicaEntryOrigin(target, 1), deadline);
        var result = await payload.ActivateAsync(manifest, activate, stream, current => current == activate, token);
        _ = await Assert.That(result.Receipts[0].Kind).IsEqualTo(GroupRecordKind.Expiration);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(removed, token)).IsNull();
        var restored = harness.Physical.RawReader.GetEntryRaw(kept, token)!;
        _ = await Assert.That(restored.ExpiresUtc).IsEqualTo(deadline);
        _ = await Assert.That(restored.CurrentVersion).IsEqualTo(new ReplicaEntryOrigin(source, 5));

        await VerifyExpiryAsync(ahead, deadline, restored);

        await VerifyDelayedRetirementAsync(harness, payload, activate, (removed, kept), deadline, PutAsync, token);
        return;

        async Task PutAsync(CacheKey key, ReplicaEntryOrigin origin, DateTime expires)
        {
            inventory.Set(new SlotKey(key.Namespace, key.Key), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("stored"), 11, expires).WithReplicaOrigin(in origin);
            await harness.Cache.SetEntryAsync(NewOperationId(), key, entry, null, (true, null), token);
        }
    }

    private static async Task VerifyDelayedRetirementAsync(
        FusedWriteHarness harness,
        RangeTransferPayload payload,
        RangeTransferRecord activate,
        (CacheKey Removed, CacheKey Kept) keys,
        DateTime deadline,
        Func<CacheKey, ReplicaEntryOrigin, DateTime, Task> put,
        CancellationToken token)
    {
        var (removed, kept) = keys;
        var source = activate.Identity.Parent.Owner;
        var target = activate.Identity.Target;
        var returned = new ReplicaEntryOrigin(source, 10);
        await put(removed, returned, deadline.AddHours(2));
        var retire = activate with { Position = new HandoffLogPosition(8, 3), Step = RangeTransferStep.Retire, Publication = new HandoffLogPosition(17, 3) };
        await payload.RetireAsync(retire, current => current == retire, token);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(removed, token)!.ReplicaOrigin).IsEqualTo(returned);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(kept, token)!.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(target, 3));
    }

    private static RangeBatchPin ExpirationPin(RangeTransferRecord freeze)
    {
        var id = freeze.Identity;
        var route = id.Parent;
        var source = route.Owner;
        var position = freeze.Position;
        var expiration = new GroupIdempotencyRecord(
            "cache",
            "00000000000a70008000000000000000",
            Encoding.UTF8.GetBytes("expired"),
            Encoding.UTF8.GetBytes("gone"),
            GroupRecordKind.Expiration,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            6,
            2)
        {
            RoutingKey = Encoding.UTF8.GetBytes("expired"),
        };
        var image = new RangeGroupImage(id.Cluster, source, 1, position, [route], [new RangeRejectionFloor(0, route.End, 4)], [expiration], [freeze.Encode()])
        {
            Grants = [new RangeGrantState("cache", 1, 10, 5, 5, 1, [])],
        };
        var status = new FollowerLogStatus(
            source.ToString("N"),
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
        return new RangeBatchPin(RangeGroupImage.Unpack(image.Pack()), status, position, true, false);
    }

    private static async Task VerifyExpiryAsync(bool ahead, DateTime deadline, NodeCacheEntry<StoredValue> restored)
    {
        var timer = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        timer.Advance(TimeSpan.FromSeconds(1));
        var guard = new ReplicaExpiryQuorum(4, ReplicaVotingConfiguration.Stable(3), 0, timer, TimeSpan.FromSeconds(2));
        var now = ahead ? deadline : deadline.AddSeconds(-1);
        var peer = ahead ? deadline.AddSeconds(-1) : deadline;
        var reply = new FollowerLogAppendResult(true, string.Empty, 4, 3)
        {
            ObservedUtcTicks = peer.Ticks,
            SentTimestamp = timer.GetTimestamp(),
        };
        guard.Observe(1, in reply);
        guard.Observe(2, reply with { CurrentTerm = 3, ObservedUtcTicks = now.Ticks });
        var error = NodeExceptionAssert.For<ServerCallException>().Throws(
            (guard, restored, now),
            static state => state.guard.RequireAgreement(state.restored.ExpiresUtc, state.now));
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        guard.Observe(2, reply with { ObservedUtcTicks = now.Ticks });
        guard.RequireAgreement(restored.ExpiresUtc, now);
    }
}
