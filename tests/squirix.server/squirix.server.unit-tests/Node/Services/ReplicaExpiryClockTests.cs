using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.LedGroupsTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// Only the leader decides expiry, on its own clock, and a key becomes absent for readers only through a committed tombstone: leaders
/// whose clocks are apart agree on what a key holds, a follower keeps the entry until the tombstone, and a restart keeps the decision.
/// </summary>
public sealed class ReplicaExpiryClockTests : ServerUnitTestBase
{
    private const string CacheName = "cache";
    private const string Key = "k";
    private static readonly TimeSpan Skew = TimeSpan.FromSeconds(30);

    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(60);

    /// <summary>A write through memory admission onto an expired key commits one record that folds the expiry, and is never reported failed.</summary>
    /// <param name="kind">The write kind.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when the test has run.</returns>
    [Test]
    [Arguments(ReplicaMutationKinds.Set)]
    [Arguments(ReplicaMutationKinds.TryAdd)]
    [Arguments(ReplicaMutationKinds.Touch)]
    public async Task AdmissionFoldsExpiryIntoWrite(string kind, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-admission");
        using var meter = new Meter("squirix-expiry-clock-admission");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(registry, clock);
        var admission = CreateAdmission(leader, meter);
        await admission.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, Key), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        var before = (await StatusAsync(registry, cancellationToken)).LastLogIndex;

        var applied = kind switch
        {
            ReplicaMutationKinds.Set => await SetAsync(admission, cancellationToken),
            ReplicaMutationKinds.TryAdd => await admission.TryAddEntryAsync(
                NewOperationId(),
                new CacheKey(CacheName, Key),
                new NodeCacheEntry<StoredValue>(StoredValue.FromText("w")),
                cancellationToken),
            _ => await admission.TouchAsync(NewOperationId(), new CacheKey(CacheName, Key), Ttl, cancellationToken),
        };

        _ = await Assert.That((await StatusAsync(registry, cancellationToken)).LastLogIndex).IsEqualTo(before + 1);
        _ = await Assert.That(await LastKindAsync(registry, cancellationToken)).IsEqualTo(kind);
        _ = await Assert.That(applied).IsEqualTo(!string.Equals(kind, ReplicaMutationKinds.Touch, StringComparison.Ordinal));
    }

    /// <summary>A leader whose clock is ahead takes over a key the earlier leader still read live and expires it through a tombstone.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AheadLeaderCommitsExpiryOnTakeover(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-ahead");
        var behind = new FakeTimeProvider(Start);
        await using (var bRegistry = await OpenRegistryAsync(dir, cancellationToken))
        await using (var b = new Leader(bRegistry, behind))
        {
            await b.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
            behind.Advance(Ttl - Skew);

            _ = await Assert.That(StoredValueProbe.Text((await b.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken))?.Value)).IsEqualTo("v");
        }

        var ahead = new FakeTimeProvider(Start + Ttl);
        await using (var aRegistry = await OpenRegistryAsync(dir, cancellationToken))
        await using (var a = new Leader(aRegistry, ahead))
        {
            _ = await a.Committer.VerifyReplicasAsync(cancellationToken);
            _ = await Assert.That(StoredValueProbe.Text(a.Raw(cancellationToken)?.Value)).IsEqualTo("v");

            _ = await Assert.That(await a.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
            _ = await Assert.That(await LastKindAsync(a.Registry, cancellationToken)).IsEqualTo(ReplicaMutationKinds.Expire);
        }

        // Back on the behind clock, the committed tombstone still decides.
        await using var againRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var again = new Leader(againRegistry, new FakeTimeProvider(Start + Ttl - Skew));
        _ = await again.Committer.VerifyReplicasAsync(cancellationToken);

        _ = await Assert.That(again.Raw(cancellationToken)).IsNull();
        _ = await Assert.That(await again.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
    }

    /// <summary>A leader whose clock is behind reads a key the earlier leader expired as absent: the tombstone, not its clock, decides.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BehindLeaderKeepsCommittedExpiry(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-behind");
        var ahead = new FakeTimeProvider(Start + Skew);
        await using (var aRegistry = await OpenRegistryAsync(dir, cancellationToken))
        await using (var a = new Leader(aRegistry, ahead))
        {
            await a.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
            ahead.Advance(Ttl);

            _ = await Assert.That(await a.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
            _ = await Assert.That(await LastKindAsync(a.Registry, cancellationToken)).IsEqualTo(ReplicaMutationKinds.Expire);
        }

        // The behind leader's clock still has the entry live; it starts from the same log and catches up.
        var behind = new FakeTimeProvider(Start + Ttl);
        await using var bRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var b = new Leader(bRegistry, behind);
        _ = await b.Committer.VerifyReplicasAsync(cancellationToken);

        _ = await Assert.That(b.Raw(cancellationToken)).IsNull();
        _ = await Assert.That(await b.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
    }

    /// <summary>The snapshot capture of the leader drops a key only once its tombstone is applied; an expired key without one is captured.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CommittedTombstoneSurvivesSnapshot(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-snapshot");
        var clock = new FakeTimeProvider(Start);
        await using var leaderRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(leaderRegistry, clock);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, "other", new NodeCacheEntry<StoredValue>(StoredValue.FromText("w"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        _ = await leader.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken);

        var captured = new List<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)>();
        await new CacheSnapshotCapture(leader.Physical, CacheExpiryAuthority.CommittedRecords).CaptureEntriesAsync(captured, clock.GetUtcNow().UtcDateTime, cancellationToken);

        var (capturedKey, _) = await Assert.That(captured).HasSingleItem();
        _ = await Assert.That(capturedKey.Key).IsEqualTo("other");
    }

    /// <summary>A touch and an expired read of one key run in one order: the touch of an expired key deletes it and reports false, and the read misses.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentTouchFollowsExpiration(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-touch");
        var clock = new FakeTimeProvider(Start);
        await using var leaderRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(leaderRegistry, clock);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);

        var touch = leader.Committer.CommitTouchAsync(NewOperationId(), CacheName, Key, Ttl, cancellationToken);
        var read = leader.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken).AsTask();
        await Task.WhenAll(touch, read);

        _ = await Assert.That(await touch).IsFalse();
        _ = await Assert.That(await read).IsNull();
        _ = await Assert.That(leader.Raw(cancellationToken)).IsNull();
    }

    /// <summary>Dispose with an expiry queued behind a commit that never ends completes within one shutdown budget and reports the leak once.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeBoundsExpiryOnGate(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-dispose");
        var clock = new FakeTimeProvider(Start);
        var shutdownClock = new FakeTimeProvider(Start);
        var budget = TimeSpan.FromMilliseconds(50);
        var log = new EventRecordingLogger();
        var gateway = new ReplicaCommitterDoubles.ParkingGateway { HeldNode = "n2" };
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = TestCache.CreateStoredValue(clock, committedRecords: true);
        var committer = CreateCommitter(registry, gateway, new RequestCacheAdapter<StoredValue>(physical), clock, log, (shutdownClock, budget));
        try
        {
            await committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
            clock.Advance(Ttl);

            // Both followers park the next write, which holds the commit gate; the expiry queues behind it.
            gateway.Arm();
            var stuck = committer.CommitSetAsync(NewOperationId(), CacheName, "other", new NodeCacheEntry<StoredValue>(StoredValue.FromText("w")), cancellationToken);
            await gateway.Entered.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            var expiry = committer.ExpireAsync(CacheName, Key, cancellationToken);

            var disposal = committer.DisposeAsync().AsTask();
            shutdownClock.Advance(budget);
            await disposal.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

            // The gate drain reports its leak once; the expiry it faults may end before the expiration coordinator needs to report one.
            _ = await Assert.That(log.Count(4005)).IsEqualTo(1);
            _ = await Assert.That(log.Count(4032)).IsLessThanOrEqualTo(1);
            _ = await Assert.That(stuck.IsCompleted).IsFalse();
            _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException, NodeCacheEntry<StoredValue>?>(
                new ValueTask<NodeCacheEntry<StoredValue>?>(expiry),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);

            gateway.Release();
            gateway.ReleaseHeld();
            await stuck.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            if (committer.RunningPipeline is { } pipeline)
                _ = await Assert.That(await pipeline.CloseAsync()).IsNull();
            if (committer.Coordinator is { } coordinator)
                await coordinator.DisposeAsync();
        }
        finally
        {
            gateway.Release();
            gateway.ReleaseHeld();
            await committer.DisposeAsync();
        }
    }

    /// <summary>A replica applying the committed records keeps the entry past its deadline on its own clock until the tombstone is applied.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FollowerKeepsEntryUntilTombstoneCommit(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-follower");
        var clock = new FakeTimeProvider(Start);
        await using var leaderRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(leaderRegistry, clock);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        _ = await leader.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken);
        var records = await RecordsAsync(leader.Registry, cancellationToken);
        var followerPhysical = TestCache.CreateStoredValue(new FakeTimeProvider(Start + (Ttl * 10)), committedRecords: true);
        var follower = new RequestCacheAdapter<StoredValue>(followerPhysical);

        await ReplicaCacheApplier.ApplyAsync(follower, records[0], cancellationToken);
        var beforeTombstone = await follower.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken);
        await ReplicaCacheApplier.ApplyAsync(follower, records[1], cancellationToken);

        _ = await Assert.That(records.Count).IsEqualTo(2);
        _ = await Assert.That(StoredValueProbe.Text(beforeTombstone?.Value)).IsEqualTo("v");
        _ = await Assert.That(await follower.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
    }

    /// <summary>An expired read whose tombstone cannot reach a majority is refused retryably, and the entry stays in memory.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NoMajorityExpiredReadIsRefusedRetryably(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-nomajority");
        var clock = new FakeTimeProvider(Start);
        await using var leaderRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(leaderRegistry, clock);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        leader.Gateway.Set("n2", FollowerMode.Down);
        leader.Gateway.Set("n3", FollowerMode.Down);
        clock.Advance(Ttl);

        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException, NodeCacheEntry<StoredValue>?>(
            leader.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(refused.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(refused.Message).IsEqualTo(ServerOpContract.ExpirationPendingDetail);
        _ = await Assert.That(StoredValueProbe.Text(leader.Raw(cancellationToken)?.Value)).IsEqualTo("v");
    }

    /// <summary>An update through memory admission of an expired key whose expiry cannot reach a majority fails instead of answering false, and the entry stays in memory.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when the test has run.</returns>
    [Test]
    public async Task NoMajorityExpiredUpdateFails(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-update-nomajority");
        using var meter = new Meter("squirix-expiry-clock-update-nomajority");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(registry, clock);
        var admission = CreateAdmission(leader, meter);
        await admission.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, Key), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        leader.Gateway.Set("n2", FollowerMode.Down);
        leader.Gateway.Set("n3", FollowerMode.Down);
        clock.Advance(Ttl);

        _ = await NodeAsyncAssert.ThrowsAsync<SquirixException, bool>(
            admission.UpdateAsync(NewOperationId(), new CacheKey(CacheName, Key), StoredValue.FromText("w"), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(StoredValueProbe.Text(leader.Raw(cancellationToken)?.Value)).IsEqualTo("v");
    }

    /// <summary>A restart replays the committed tombstone: the expired value does not come back.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartDoesNotRestoreExpiredValue(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-restart");
        var clock = new FakeTimeProvider(Start);
        await using (var leaderRegistry = await OpenRegistryAsync(dir, cancellationToken))
        await using (var leader = new Leader(leaderRegistry, clock))
        {
            await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
            clock.Advance(Ttl);
            _ = await Assert.That(await leader.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
        }

        await using var restartedRegistry = await OpenRegistryAsync(dir, cancellationToken);

        await using var restarted = new Leader(restartedRegistry, new FakeTimeProvider(Start));
        _ = await restarted.Committer.VerifyReplicasAsync(cancellationToken);

        _ = await Assert.That(restarted.Raw(cancellationToken)).IsNull();
    }

    /// <summary>A restart rebuilds a client outcome that more expiration tombstones than the idempotency store holds followed: a retry replays it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartReplaysOutcomeBehindTombstones(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-rebuild");
        var options = new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, IdempotencyCapacity = 4 };
        var clock = new FakeTimeProvider(Start);
        var operationId = NewOperationId();
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"));
        ulong written;
        await using (var registry = await OpenRegistryAsync(dir, options, cancellationToken))
        await using (var leader = new Leader(registry, clock))
        {
            await leader.Committer.CommitSetAsync(operationId, CacheName, Key, entry, cancellationToken);
            for (var i = 0; i < 5; i++)
            {
                var expired = "expired-" + i.ToString(CultureInfo.InvariantCulture);
                leader.Physical.Set(new CacheKey(CacheName, expired), new NodeCacheEntry<StoredValue>(StoredValue.FromText("x"), 1, Start.UtcDateTime), cancellationToken);
                _ = await leader.Committer.ExpireAsync(CacheName, expired, cancellationToken);
            }

            written = (await StatusAsync(registry, cancellationToken)).LastLogIndex;
            var tombstones = 0;
            var records = await RecordsAsync(registry, cancellationToken);
            for (var i = 0; i < records.Count; i++)
                tombstones += string.Equals(records[i].MutationKind, ReplicaMutationKinds.Expire, StringComparison.Ordinal) ? 1 : 0;

            _ = await Assert.That(tombstones).IsEqualTo(5);
        }

        await using var restartedRegistry = await OpenRegistryAsync(dir, options, cancellationToken);
        await using var restarted = new Leader(restartedRegistry, clock);
        await restarted.Committer.CommitSetAsync(operationId, CacheName, Key, entry, cancellationToken);

        _ = await Assert.That((await StatusAsync(restartedRegistry, cancellationToken)).LastLogIndex).IsEqualTo(written);
    }

    /// <summary>A touch of a live key wins over the expiry: a later read past the old deadline finds the entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TouchBeforeDeadlineWins(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-touch-live");
        var clock = new FakeTimeProvider(Start);
        await using var leaderRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(leaderRegistry, clock);
        await leader.Committer.CommitSetAsync(NewOperationId(), CacheName, Key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl - Skew);

        var touched = await leader.Committer.CommitTouchAsync(NewOperationId(), CacheName, Key, Ttl, cancellationToken);
        clock.Advance(Skew);

        _ = await Assert.That(touched).IsTrue();
        _ = await Assert.That(StoredValueProbe.Text((await leader.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken))?.Value)).IsEqualTo("v");
    }

    /// <summary>
    /// An update through memory admission of an expired key without a tombstone commits one record that deletes the key before it answers
    /// false, a retry replays that answer, and a leader whose clock is behind still reads the key absent.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when the test has run.</returns>
    [Test]
    public async Task UpdateCommitsExpiryBeforeAnswering(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-update");
        using var meter = new Meter("squirix-expiry-clock-update");
        var clock = new FakeTimeProvider(Start + Skew);
        var operationId = NewOperationId();
        await using (var registry = await OpenRegistryAsync(dir, cancellationToken))
        await using (var leader = new Leader(registry, clock))
        {
            var admission = CreateAdmission(leader, meter);
            await admission.SetEntryAsync(
                NewOperationId(),
                new CacheKey(CacheName, Key),
                new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl),
                cancellationToken);
            clock.Advance(Ttl);
            var before = (await StatusAsync(registry, cancellationToken)).LastLogIndex;

            var updated = await admission.UpdateAsync(operationId, new CacheKey(CacheName, Key), StoredValue.FromText("w"), cancellationToken);
            var records = await RecordsAsync(registry, cancellationToken);
            var written = (await StatusAsync(registry, cancellationToken)).LastLogIndex;
            var retried = await admission.UpdateAsync(operationId, new CacheKey(CacheName, Key), StoredValue.FromText("w"), cancellationToken);

            _ = await Assert.That(updated).IsFalse();
            _ = await Assert.That(written).IsEqualTo(before + 1);
            _ = await Assert.That(records[^1].MutationKind).IsEqualTo(ReplicaMutationKinds.Update);
            _ = await Assert.That(records[^1].ExpiresUtcTicks).IsNotEqualTo(0L);
            _ = await Assert.That(leader.Raw(cancellationToken)).IsNull();
            _ = await Assert.That(retried).IsFalse();
            _ = await Assert.That((await StatusAsync(registry, cancellationToken)).LastLogIndex).IsEqualTo(written);
        }

        // The behind leader's clock still has the entry live; the committed update record, not its clock, decides.
        await using var behindRegistry = await OpenRegistryAsync(dir, cancellationToken);
        await using var behind = new Leader(behindRegistry, new FakeTimeProvider(Start + Ttl));
        _ = await behind.Committer.VerifyReplicasAsync(cancellationToken);

        _ = await Assert.That(behind.Raw(cancellationToken)).IsNull();
        _ = await Assert.That(await behind.Cache.GetEntryAsync(new CacheKey(CacheName, Key), cancellationToken)).IsNull();
    }

    /// <summary>An update through memory admission of an absent key answers false without a record; one of a live key commits the new value.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when the test has run.</returns>
    [Test]
    public async Task UpdateOfAbsentOrLiveKeyIsUnchanged(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-clock-update-live");
        using var meter = new Meter("squirix-expiry-clock-update-live");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var leader = new Leader(registry, clock);
        var admission = CreateAdmission(leader, meter);
        await admission.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, "other"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("x")), cancellationToken);
        var beforeAbsent = (await StatusAsync(registry, cancellationToken)).LastLogIndex;

        var absent = await admission.UpdateAsync(NewOperationId(), new CacheKey(CacheName, Key), StoredValue.FromText("w"), cancellationToken);
        var afterAbsent = (await StatusAsync(registry, cancellationToken)).LastLogIndex;
        await admission.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, Key), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl - Skew);
        var live = await admission.UpdateAsync(NewOperationId(), new CacheKey(CacheName, Key), StoredValue.FromText("w"), cancellationToken);

        _ = await Assert.That(absent).IsFalse();
        _ = await Assert.That(afterAbsent).IsEqualTo(beforeAbsent);
        _ = await Assert.That(live).IsTrue();
        _ = await Assert.That(await LastKindAsync(registry, cancellationToken)).IsEqualTo(ReplicaMutationKinds.Update);
        _ = await Assert.That(StoredValueProbe.Text(leader.Raw(cancellationToken)?.Value)).IsEqualTo("w");
    }

    /// <summary>Creates the memory admission of a leader as a replicated host wires it, over a gate far from any pressure.</summary>
    /// <param name="leader">The leader.</param>
    /// <param name="meter">The meter of the gate.</param>
    /// <returns>The admission decorator.</returns>
    private static MemoryAdmissionCacheDecorator<StoredValue> CreateAdmission(Leader leader, Meter meter)
    {
        var gate = new PressureGate(new StateEvaluator(new PressureOptions { MaxEstimatedCacheBytes = 10_000_000_000 }), new MemoryUsageAccounting(leader.Physical), "n1", meter);
        return CachePipelineRegistration.CreateAdmissionDecorator(
            leader.Cache,
            gate,
            new AdmissionSizeEstimator<StoredValue>(),
            Bind.To<ReplicaGroupRegistry, Func<string, string, string, bool>>(
                leader.Registry,
                static r => (cacheName, _, operationId) => r.HasRecordedOutcome("n1", cacheName, operationId)));
    }

    private static async Task<string> LastKindAsync(ReplicaGroupRegistry registry, CancellationToken cancellationToken) =>
        (await RecordsAsync(registry, cancellationToken))[^1].MutationKind;

    private static async Task<List<ReplicaLogRecord>> RecordsAsync(ReplicaGroupRegistry registry, CancellationToken cancellationToken)
    {
        if (!registry.TryGetLog("n1", out var log))
            throw new InvalidOperationException("The owned group log is not open.");

        var read = await log.ReadEntriesAsync(1, 64, cancellationToken);
        var records = new List<ReplicaLogRecord>(read.Entries.Count);
        foreach (var entry in read.Entries)
            records.Add(ReplicaLogCodec.DecodeBorrowed(entry.Payload) ?? ThrowHelper.Throw<ReplicaLogRecord>(new InvalidOperationException("The log entry must decode.")));

        return records;
    }

    private static async Task<bool> SetAsync(MemoryAdmissionCacheDecorator<StoredValue> admission, CancellationToken cancellationToken)
    {
        await admission.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, Key), new NodeCacheEntry<StoredValue>(StoredValue.FromText("w")), cancellationToken);
        return true;
    }

    /// <summary>The owner of group n1 over an open registry: a committed-records cache and a committer on one fake clock.</summary>
    private sealed class Leader : IAsyncDisposable
    {
        internal Leader(ReplicaGroupRegistry registry, FakeTimeProvider clock)
        {
            Registry = registry;
            Physical = TestCache.CreateStoredValue(clock, committedRecords: true);
            var local = new RequestCacheAdapter<StoredValue>(Physical);
            Committer = CreateCommitter(registry, Gateway, local, clock);
            Cache = new ReplicatedCache(local, LeadOwn(Committer));
        }

        internal ReplicatedCache Cache { get; }

        internal ReplicaGroupCommitter Committer { get; }

        internal ScriptedGateway Gateway { get; } = new();

        internal ICacheOwner<StoredValue> Physical { get; }

        internal ReplicaGroupRegistry Registry { get; }

        public ValueTask DisposeAsync() => Committer.DisposeAsync();

        internal NodeCacheEntry<StoredValue>? Raw(CancellationToken cancellationToken) => Physical.RawReader.GetEntryRaw(new CacheKey(CacheName, Key), cancellationToken);
    }
}
