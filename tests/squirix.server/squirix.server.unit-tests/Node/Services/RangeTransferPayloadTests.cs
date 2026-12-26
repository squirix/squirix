using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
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

/// <summary>Range payloads carry absolute expiry, CAS identity, deletion outcomes and exact source retirement bounds.</summary>
public sealed partial class RangeTransferPayloadTests
{
    /// <summary>Matching the key and generation is insufficient without matching bytes and absolute deadline.</summary>
    [Test]
    public async Task ReuseRequiresExactFrozenEntry()
    {
        var source = Guid.NewGuid();
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, source, 1);
        var interval = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, Guid.NewGuid(), 1, 1, null, null);
        var position = new HandoffLogPosition(7, 2);
        var freeze = new RangeTransferRecord(interval, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
        var deadline = DateTime.UnixEpoch.AddDays(1);
        var original = new ReplicaEntryOrigin(source, 5);
        var local = new NodeCacheEntry<StoredValue>(StoredValue.FromText("kept"), 11, deadline).WithReplicaOrigin(in original);
        var item = new ReplicaStateEntry("cache", Encoding.UTF8.GetBytes("key"), ReplicaCacheApplier.EncodeEntry(local), deadline.Ticks);
        _ = await Assert.That(ReferenceEquals(local, RangeTransferPayload.ResolveEntry(in item, freeze, local))).IsTrue();

        NodeCacheEntry<StoredValue>[] mismatches =
        [
            new NodeCacheEntry<StoredValue>(StoredValue.FromText("lost"), 11, deadline).WithReplicaOrigin(in original),
            new NodeCacheEntry<StoredValue>(local.Value, 11, deadline.AddTicks(1)).WithReplicaOrigin(in original),
            new NodeCacheEntry<StoredValue>(local.Value, 12, deadline).WithReplicaOrigin(in original),
            local.WithReplicaOrigin(new ReplicaEntryOrigin(source, 4)),
        ];
        foreach (var mismatch in mismatches)
        {
            var fallback = RangeTransferPayload.ResolveEntry(in item, freeze, mismatch);
            _ = await Assert.That(ReferenceEquals(mismatch, fallback)).IsFalse();
            _ = await Assert.That(fallback.ExpiresUtc).IsEqualTo(deadline);
            _ = await Assert.That(ReplicaCacheApplier.EncodeEntry(fallback).AsSpan().SequenceEqual(item.Payload.Span)).IsTrue();
        }
    }

    /// <summary>A lost source pin invalidates this spool even if an adjacent apply finishes before cleanup.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ExportRejectsTransientPinLoss(CancellationToken token)
    {
        using var root = new TempDirectory("export-pin");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);
        var interval = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, Guid.NewGuid(), 1, 1, null, null);
        var position = new HandoffLogPosition(7, 2);
        var freeze = new RangeTransferRecord(interval, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
        var pin = ColocatedPin(freeze);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("kept"), 11)
            .WithReplicaOrigin(new ReplicaEntryOrigin(route.Owner, 5));
        inventory.Set(new SlotKey("cache", "kept"), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", "kept"), entry, null, (true, null), token);
        await using var spool = new MemoryStream();
        var interrupted = false;

        var export = RangeHandoffDriver.ExportLocalAsync(payload, freeze, Current, () => spool, token);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            export,
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(interrupted).IsTrue();
        _ = await Assert.That(spool.CanRead).IsFalse();
        _ = await Assert.That(Current()).IsNotNull();
        await using var retry = await RangeHandoffDriver.ExportLocalAsync(payload, freeze, Current, static () => new MemoryStream(), token);
        _ = await Assert.That(retry.Length).IsGreaterThan(0L);
        return;

        RangeBatchPin? Current()
        {
            if (interrupted || spool.Length == 0)
                return pin;

            interrupted = true;
            return null;
        }
    }

    /// <summary>A late source cleanup cannot remove the target copy or a newer return to the source.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ColocatedTransferKeepsConditionalState(CancellationToken token)
    {
        using var root = new TempDirectory("range-payload");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var source = Guid.NewGuid();
        var target = Guid.NewGuid();
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, source, 1);
        var interval = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, target, 1, 1, null, null);
        var position = new HandoffLogPosition(7, 2);
        var freeze = new RangeTransferRecord(interval, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
        var pin = ColocatedPin(freeze);
        var key = new CacheKey("cache", "kept");
        var gone = new CacheKey("cache", "gone");
        var deadline = harness.Clock.GetUtcNow().UtcDateTime.AddHours(1);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("kept"), 11, deadline);
        var original = new ReplicaEntryOrigin(source, 5);
        await PutAsync(key, original);
        _ = await Assert.That(await payload.PrepareAsync(interval, new HandoffLogPosition(4, 1), token)).IsNull();
        _ = await Assert.That(await payload.PrepareAsync(interval, new HandoffLogPosition(6, 2), token)).IsNotNull();
        await using var stream = new MemoryStream();
        var length = await payload.ExportAsync(freeze, () => pin, stream, token);
        await VerifyLimitsAsync(payload, freeze, pin, length, token);
        stream.Position = 0;
        var manifest = await RangeTransferChunks.SendAsync(freeze, stream, length, static (_, _, _, _) => ValueTask.CompletedTask, token);
        var activate = new RangeTransferRecord(
            interval,
            new HandoffLogPosition(3, 2),
            RangeTransferStep.Activate,
            position,
            manifest.Count,
            manifest.Digest,
            Seal: new HandoffLogPosition(2, 2),
            Decision: new HandoffLogPosition(16, 3));
        await PutAsync(gone, new ReplicaEntryOrigin(target, 1));
        await RejectInvalidActivationAsync(payload, manifest, activate, stream, token);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(key, token)!.ReplicaOrigin).IsEqualTo(original);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(gone, token)!.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(target, 1));
        await VerifyRetirementAsync(harness, payload, (manifest, activate, stream), (key, gone, original, deadline), PutAsync, token);

        await RejectLateEntriesAsync(payload, freeze, pin, key, PutAsync, token);
        return;

        async Task PutAsync(CacheKey item, ReplicaEntryOrigin origin)
        {
            inventory.Set(new SlotKey(item.Namespace, item.Key), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
            await harness.Cache.SetEntryAsync(NewOperationId(), item, entry.WithReplicaOrigin(in origin), null, (true, null), token);
        }
    }

    private static RangeBatchPin ColocatedPin(RangeTransferRecord freeze)
    {
        var interval = freeze.Identity;
        var route = interval.Parent;
        var source = route.Owner;
        var position = freeze.Position;
        var receipt = new GroupIdempotencyRecord(
            "cache",
            "00000000000a70008000000000000000",
            Encoding.UTF8.GetBytes("identity"),
            Encoding.UTF8.GetBytes("gone"),
            GroupRecordKind.Expiration,
            DateTime.UnixEpoch,
            DateTime.UnixEpoch,
            4,
            1)
        { RoutingKey = Encoding.UTF8.GetBytes("gone") };
        var grant = new RangeGrantState("cache", 1, 10, 5, 5, 1, []);
        var image = new RangeGroupImage(interval.Cluster, source, 1, position, [route], [new RangeRejectionFloor(0, route.End, 4)], [receipt], [freeze.Encode()])
        {
            Quota = new RangeQuotaShare(10, 5),
            Grants = [grant with { Keys = grant.Keys.Add("kept") }],
        };
        image = RangeOccupiedCharges.Source(image, freeze);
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
        return new RangeBatchPin(image, status, position, true, false);
    }

    private static async Task VerifyLimitsAsync(
        RangeTransferPayload payload, RangeTransferRecord freeze, RangeBatchPin pin, long length, CancellationToken token)
    {
        await using var tooSmall = new MemoryStream();
        _ = await NodeAsyncAssert.ThrowsAsync<RangeExportLimitException>(
            payload.ExportAsync(freeze, CurrentPin, tooSmall, token, maximumBytes: length - 1),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            token);
        _ = await Assert.That(tooSmall.Length).IsLessThan(length);
        await using var exact = new MemoryStream();
        _ = await Assert.That(await payload.ExportAsync(freeze, CurrentPin, exact, token, maximumBytes: length)).IsEqualTo(length);
        return;

        RangeBatchPin? CurrentPin()
        {
            return pin;
        }
    }

    private static async Task RejectInvalidActivationAsync(
        RangeTransferPayload payload, RangeTransferManifest manifest, RangeTransferRecord activate, MemoryStream stream, CancellationToken token)
    {
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            payload.ActivateAsync(manifest, activate, stream, static _ => false, token),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            token);
        var damaged = stream.ToArray();
        damaged[^1] ^= 1;

        await using var corrupted = new MemoryStream(damaged);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            payload.ActivateAsync(manifest, activate, corrupted, IsCurrent, token),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            token);
        return;

        bool IsCurrent(RangeTransferRecord current)
        {
            return current == activate;
        }
    }

    private static async Task VerifyRetirementAsync(
        FusedWriteHarness harness,
        RangeTransferPayload payload,
        (RangeTransferManifest Manifest, RangeTransferRecord Activate, MemoryStream Stream) transfer,
        (CacheKey Key, CacheKey Gone, ReplicaEntryOrigin Original, DateTime Deadline) expected,
        Func<CacheKey, ReplicaEntryOrigin, Task> put,
        CancellationToken token)
    {
        var (manifest, activate, stream) = transfer;
        var (key, gone, original, deadline) = expected;
        var target = activate.Identity.Target;
        var source = activate.Identity.Parent.Owner;
        var result = await payload.ActivateAsync(manifest, activate, stream, current => current == activate, token);
        _ = await Assert.That(result.Receipts[0].Kind).IsEqualTo(GroupRecordKind.Expiration);
        _ = await Assert.That(result.Floors[0].Issued).IsEqualTo(4L);
        _ = await Assert.That(result.SourceGrants[0].Units).IsEqualTo(1);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(gone, token)).IsNull();
        var retire = activate with { Position = new HandoffLogPosition(8, 2), Step = RangeTransferStep.Retire, Publication = new HandoffLogPosition(17, 3) };
        await payload.RetireAsync(retire, current => current == retire, token);
        var restored = harness.Physical.RawReader.GetEntryRaw(key, token)!;
        _ = await Assert.That(restored.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(target, 3));
        _ = await Assert.That(restored.CurrentVersion).IsEqualTo(original);
        _ = await Assert.That(restored.Version).IsEqualTo(11L);
        _ = await Assert.That(restored.ExpiresUtc).IsEqualTo(deadline);
        var newer = new ReplicaEntryOrigin(source, 10);
        await put(key, newer);
        var recovered = await RangeTransferPayload.ReadMetadataAsync(manifest, activate, stream, token);
        _ = await Assert.That(recovered.Receipts[0].OperationId).IsEqualTo(result.Receipts[0].OperationId);
        _ = await Assert.That(recovered.Floors[0]).IsEqualTo(result.Floors[0]);
        _ = await Assert.That(recovered.SourceGrants[0]).IsEqualTo(result.SourceGrants[0]);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            RangeTransferPayload.ReadMetadataAsync(manifest, activate with { Step = RangeTransferStep.Seal }, stream, token),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            token);
        await payload.RetireAsync(retire, current => current == retire, token);
        _ = await Assert.That(harness.Physical.RawReader.GetEntryRaw(key, token)!.ReplicaOrigin).IsEqualTo(newer);
    }

    private static async Task RejectLateEntriesAsync(
        RangeTransferPayload payload,
        RangeTransferRecord freeze,
        RangeBatchPin pin,
        CacheKey key,
        Func<CacheKey, ReplicaEntryOrigin, Task> put,
        CancellationToken token)
    {
        var position = freeze.Position;
        var source = freeze.Identity.Parent.Owner;

        // A source effect at the freeze index is outside the frozen prefix, just like a later write.
        foreach (var index in new[] { position.Index, position.Index + 1 })
        {
            await put(key, new ReplicaEntryOrigin(source, index));
            await using var invalid = new MemoryStream();
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
                payload.ExportAsync(freeze, Current, invalid, token),
                TimeSpan.FromSeconds(10),
                TimeProvider.System,
                token);
        }

        return;

        RangeBatchPin? Current()
        {
            return pin;
        }
    }
}
