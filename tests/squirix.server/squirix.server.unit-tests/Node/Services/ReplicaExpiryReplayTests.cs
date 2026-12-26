using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaExpiryKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks durable expiry decisions against a snapshot that still contains the previous version.</summary>
public sealed class ReplicaExpiryReplayTests : ServerUnitTestBase
{
    private const string Key = "clock{expiry}";

    /// <summary>A skewed replica restores the pre-expiry image, replays the tombstone and preserves a later recreate.</summary>
    /// <param name="offset">Replica offset in seconds, bounded by ten seconds relative to the decision clock.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(-10)]
    [Arguments(10)]
    public async Task ClockShiftCannotUndoTombstone(int offset, CancellationToken token)
    {
        using var dir = new TempDirectory("expiry-replay");
        var reference = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, token);
        await using var leader = new Leader(registry, new ScriptedGateway(), reference);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("old"), 1, null, Ttl);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, entry, token);
        var anchor = (await StatusAsync(registry, token)).CommitIndex;
        var snapshot = new List<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)>();
        var capture = new CacheSnapshotCapture(leader.Physical, CacheExpiryAuthority.CommittedRecords);
        await capture.CaptureEntriesAsync(snapshot, reference.GetUtcNow().UtcDateTime, token);
        var (key, original) = await Assert.That(snapshot).HasSingleItem();
        reference.Advance(Ttl - TimeSpan.FromSeconds(1));
        var live = await leader.Committer.ExpireAsync(CacheName, Key, token);
        _ = await Assert.That(StoredValueProbe.Text(live?.Value)).IsEqualTo("old");
        reference.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(await leader.Committer.ExpireAsync(CacheName, Key, token)).IsNull();
        var tombstone = (await StatusAsync(registry, token)).CommitIndex;
        _ = await Assert.That(tombstone).IsGreaterThan(anchor);

        _ = await Assert.That(registry.TryGetLog("n1", out var log)).IsTrue();
        var replicaClock = new FakeTimeProvider(reference.GetUtcNow().AddSeconds(offset));
        ICacheOwner<StoredValue> physical = new AcorinCacheAdapter<StoredValue>(
            new NodeCache<SlotValue>(replicaClock, null, expiry: DeadlineAuthority.CommittedRecords),
            replicaClock);
        await physical.InsertRecoveryAsync(key, original, token);
        _ = await Assert.That(physical.GetValue(key, token).Found).IsTrue();
        var local = new RequestCacheAdapter<StoredValue>(physical);
        var replay = new ReplicaGroupApplier(local, NullLogger.Instance, "n1", "n2");
        await replay.CatchUpAsync(log!, anchor, tombstone, token);
        _ = await Assert.That(physical.GetValue(key, token).Found).IsFalse();
        _ = await Assert.That(replay.AppliedIndex).IsEqualTo(tombstone);
        _ = await Assert.That((await log!.AdvanceAppliedAsync(replay.AppliedIndex, token)).Success).IsTrue();
        _ = await Assert.That(await log.CompactThroughAsync(tombstone, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, Entry("fresh"), token);
        var delayed = await leader.Committer.ExpireAsync(CacheName, Key, token);
        _ = await Assert.That(StoredValueProbe.Text(delayed?.Value)).IsEqualTo("fresh");
        await replay.CatchUpAsync(log, tombstone, (await StatusAsync(registry, token)).CommitIndex, token);
        _ = await Assert.That(StoredValueProbe.Text(physical.GetValue(key, token).Value)).IsEqualTo("fresh");
    }
}
