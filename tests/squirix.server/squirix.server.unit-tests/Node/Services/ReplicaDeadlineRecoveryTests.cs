using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks an expiring version across mutation replay, receipt retirement and transfer.</summary>
public sealed class ReplicaDeadlineRecoveryTests : ServerUnitTestBase
{
    /// <summary>A CAS preserves the deadline down to the tick even when its retry result has been collected before transfer.</summary>
    /// <param name="token">Cancels the cache operations.</param>
    [Test]
    public async Task MovedCasKeepsDeadlineAfterCollection(CancellationToken token)
    {
        var now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var deadline = now.UtcDateTime.AddMinutes(20).AddTicks(195);
        var key = new CacheKey("cache", "item");
        var first = new ReplicaEntryOrigin(Source.GroupId, 2);
        var original = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 1, deadline).WithReplicaOrigin(in first);
        var cache = new ReplicaOwnerTestKit.StubCache();
        await cache.SetEntryAsync("seed", key, original, token);
        var factory = new ReplicaMutationFactory(cache, Source.StorageId, 2, new FakeTimeProvider(now), NullLogger.Instance)
        {
            EntryPolicy = new ReplicaEntryPolicy(ClusterId),
        };
        var id = Guid.CreateVersion7(now).ToString("N");
        var replacement = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(43)) { ExpectedVersion = new ReplicaEntryVersion(first) };
        var prepared = await factory.PrepareReplaceEntryAsync(id, key.Namespace, key.Key, replacement, 3, token);
        var mutation = ReplicaLogCodec.DecodeBorrowed(prepared.CanonicalPayload)!.Value;
        var codec = new RangeMutationCodec(ClusterId, Parent, 1);
        var position = new HandoffLogPosition(3, 2);
        var replayed = RangeMutationCodec.Read(codec.Encode(in mutation), position, out _);
        _ = await Assert.That(replayed.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
        _ = await Assert.That(ReplicaCacheApplier.Resolve(in replayed, out var applied, out _)).IsEqualTo(ReplicaEffectKind.Upsert);
        var version = new ReplicaEntryOrigin(Source.GroupId, replayed.LogIndex);
        var entry = applied!.WithReplicaOrigin(in version);
        _ = await Assert.That(entry.ExpiresUtc).IsEqualTo(deadline);

        var prefix = await CollectAndRestoreAsync(replayed, now);
        var bytes = RangeTransferPayload.EncodeItem(key, prefix.ForDeadlineRead(entry, now.AddMinutes(1).UtcDateTime));
        var stored = ReplicaHandoffImageCodec.Decode(bytes.AsMemory(ReplicaHandoffImageCodec.PrefixLength)).Entry!.Value;
        var cut = new HandoffLogPosition(5, 2);
        var freeze = Freeze with { Position = cut, Freeze = cut };
        var activated = new ReplicaEntryOrigin(Target.GroupId, 9);
        var moved = RangeTransferPayload.ResolveEntry(in stored, freeze, null).MoveToReplica(in activated);
        _ = await Assert.That(moved.Value.Integer).IsEqualTo(43L);
        _ = await Assert.That(moved.CurrentVersion).IsEqualTo(version);
        _ = await Assert.That(moved.ExpiresUtc).IsEqualTo(deadline);
        var lastLive = deadline.AddTicks(-1);
        _ = await Assert.That(ReplicaMutationDecisions.DecideReplaceEntry(moved, replacement, lastLive).Entry).IsNull();
        var next = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(44)) { ExpectedVersion = new ReplicaEntryVersion(version) };
        var accepted = ReplicaMutationDecisions.DecideReplaceEntry(moved, next, lastLive);
        _ = await Assert.That(accepted.Entry).IsNotNull();
        _ = await Assert.That(accepted.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
        _ = await Assert.That(ReplicaMutationDecisions.DecideReplaceEntry(moved, next, deadline).Entry).IsNull();
        _ = await Assert.That(ReplicaMutationDecisions.DecideExpire(moved, deadline)?.ExpiresUtcTicks).IsEqualTo(deadline.Ticks);
    }

    private static async Task<RangeServingPrefix> CollectAndRestoreAsync(ReplicaLogRecord replayed, DateTimeOffset now)
    {
        var position = new HandoffLogPosition(replayed.LogIndex, replayed.Term);
        var image = Image(Source) with { Applied = position, Receipts = [ReplicaOutcomeRecovery.OutcomeOf(in replayed, true)] };
        var collect = new RangeRetryRecord(ClusterId, Source.GroupId, 1, new HandoffLogPosition(4, 2), now.UtcTicks);
        var restored = RangeGroupImage.Unpack(RangeRetryCollection.Apply(image, image.Restore(), collect, null).Pack());
        _ = await Assert.That(restored.Receipts.Length).IsEqualTo(0);
        _ = await Assert.That(restored.Floors[0].Issued).IsEqualTo(now.ToUnixTimeMilliseconds());
        _ = await Assert.That(ReplicaOperationWindow.CanStart(replayed.OperationId, now, restored.Floors[0].Issued)).IsFalse();
        return new RangeServingPrefix(restored);
    }
}
