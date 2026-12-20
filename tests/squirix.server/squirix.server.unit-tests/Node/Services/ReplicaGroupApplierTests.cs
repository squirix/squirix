using System;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>A group applier catches memory up from a group log in batches, and raises its applied index only upward.</summary>
public sealed class ReplicaGroupApplierTests : ServerUnitTestBase
{
    private const string GroupId = "grp-applier";
    private const int ReseededEventId = 4027;
    private const ulong WaiterCount = 200;
    private const ulong RegisteringThreads = 4;

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Applying a voting configuration advances the applied index without mutating the cache.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task VotingEntryHasNoCacheEffect(CancellationToken cancellationToken)
    {
        var cache = new StubCache();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, GroupId, "n1");
        var voting = ReplicaVotingConfiguration.Stable(3);
        var config = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n3"], in voting);
        var payload = new byte[ReplicaVotingRecordCodec.Measure(config)];
        ReplicaVotingRecordCodec.Write(config, payload);

        await applier.ApplyAsync(1, payload, cancellationToken);

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(1UL);
        _ = await Assert.That(cache.Applied.ToArray()).IsEmpty();
    }

    /// <summary>A durable applied index above the in-memory one raises the applied index and logs the gap, without applying anything.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CatchUpReseedsUpwardWhenDurableMoves(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-applier-reseed");
        await using var log = await SeedAsync(dir, 3, cancellationToken);
        var cache = new StubCache();
        var events = new EventRecordingLogger();
        var applier = new ReplicaGroupApplier(cache, events, GroupId, "n1");

        await applier.CatchUpAsync(log, 0UL, 2UL, cancellationToken);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(2UL);
        _ = await Assert.That(events.Count(ReseededEventId)).IsEqualTo(0);

        await applier.CatchUpAsync(log, 3UL, 3UL, cancellationToken);

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        _ = await Assert.That(events.Count(ReseededEventId)).IsEqualTo(1);
        _ = await Assert.That(events.Find(ReseededEventId)?.Level).IsEqualTo(ServerLogLevel.Warning);
        await SequenceAssert.EqualAsync(["k1", "k2"], cache.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>A reader waiting for an unapplied index completes as soon as the applied index reaches it, and not on a smaller advance.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WaitAppliedWakesOnAdvance(CancellationToken cancellationToken)
    {
        var applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance, GroupId, "n1");
        applier.ResetTo(2UL);
        var wait = applier.WaitAppliedAsync(5UL, cancellationToken);

        applier.ResetTo(4UL);
        var belowIndex = wait.IsCompleted;
        applier.ResetTo(5UL);
        await wait.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That(belowIndex).IsFalse();
        _ = await Assert.That(applier.WaitAppliedAsync(5UL, cancellationToken).IsCompletedSuccessfully).IsTrue();
    }

    /// <summary>A canceled wait ends with the cancellation and leaves the applier usable for later waiters.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WaitAppliedEndsOnCancellation(CancellationToken cancellationToken)
    {
        var applier = new ReplicaGroupApplier(new StubCache(), NullLogger.Instance, GroupId, "n1");
        using var source = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var canceled = applier.WaitAppliedAsync(1UL, source.Token);
        await source.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(canceled, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        var later = applier.WaitAppliedAsync(1UL, cancellationToken);
        applier.ResetTo(1UL);
        await later.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
    }

    /// <summary>Readers registering from several threads while the applied index advances concurrently all complete, none lost.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentWaitersAllWake(CancellationToken cancellationToken)
    {
        var race = new WaitRace(new ReplicaGroupApplier(new StubCache(), NullLogger.Instance, GroupId, "n1"), cancellationToken);
        race.RunAll();

        await Task.WhenAll(race.Waiters).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That(race.Applier.AppliedIndex).IsEqualTo(WaiterCount);
    }

    /// <summary>A durable applied index below the in-memory one never lowers it, and nothing is applied twice.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CatchUpNeverSeedsDownward(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-applier-downward");
        await using var log = await SeedAsync(dir, 3, cancellationToken);
        var cache = new StubCache();
        var events = new EventRecordingLogger();
        var applier = new ReplicaGroupApplier(cache, events, GroupId, "n1");
        await applier.CatchUpAsync(log, 0UL, 3UL, cancellationToken);

        await applier.CatchUpAsync(log, 1UL, 3UL, cancellationToken);

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        _ = await Assert.That(events.Count(ReseededEventId)).IsEqualTo(0);
        await SequenceAssert.EqualAsync(["k1", "k2", "k3"], cache.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>A backlog larger than one batch is applied in log order, starting right above the seeded applied index.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CatchUpReadsInBatchesAboveAppliedIndex(CancellationToken cancellationToken)
    {
        const int count = 1030;
        const int seeded = 5;
        using var dir = new TempDirectory("squirix-applier-batches");
        await using var log = await SeedAsync(dir, count, cancellationToken);
        var cache = new StubCache();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, GroupId, "n1");

        await applier.CatchUpAsync(log, ulong.CreateChecked(seeded), ulong.CreateChecked(count), cancellationToken);

        var expected = new string[count - seeded];
        for (var index = 0; index < expected.Length; index++)
            expected[index] = Key(ulong.CreateChecked(index + seeded + 1));

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(ulong.CreateChecked(count));
        await SequenceAssert.EqualAsync(expected, cache.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>A commit index the log does not reach densely is refused after applying what is retained, and the applied index stays there.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CatchUpRefusesGapAndKeepsAppliedIndex(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-applier-gap");
        await using var log = await SeedAsync(dir, 3, cancellationToken);
        var cache = new StubCache();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, GroupId, "n1");

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(applier.CatchUpAsync(log, 0UL, 5UL, cancellationToken), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        await SequenceAssert.EqualAsync(["k1", "k2", "k3"], cache.Applied.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>A committed source retirement prevents replay over a value already installed by the colocated target.</summary>
    /// <param name="laterFreeze">Whether another ownership generation also has a committed source freeze.</param>
    /// <param name="seededEmpty">Whether the source applier starts before receiving any committed entries.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task CatchUpKeepsColocatedTargetValue(bool laterFreeze, bool seededEmpty, CancellationToken token)
    {
        const string moved = "a{replay}";
        const string stays = "z{replay}";
        using var dir = new TempDirectory("squirix-applier-retired-source");
        var source = Guid.NewGuid();
        var group = source.ToString("N");
        await using var log = new FollowerLog(dir, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        await log.OpenSeededAsync(token);
        var scope = new HandoffInterval(RedisHashSlot.GetSlot(moved), source, Guid.NewGuid(), 1, 3, 4, null, HandoffBoundary.FromKey("cache", "m{replay}"u8));
        var cache = new StubCache();
        await cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", moved), Entry("latest-on-target"), token);
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, group, "n1") { SourceAuthority = new ReplicaSourceAuthority() };
        if (seededEmpty)
            await applier.CatchUpAsync(log, 0, 0, token);

        var through = await AppendRetiredPrefixAsync(log, scope, (moved, stays), laterFreeze, token);
        await applier.CatchUpAsync(log, 0, through, token);
        var imported = await cache.GetEntryAsync(new CacheKey("cache", moved), token);
        var retained = await cache.GetEntryAsync(new CacheKey("cache", stays), token);
        _ = await Assert.That((Encoding.UTF8.GetString(ThrowHelper.Required(imported, "Missing imported entry.").Value.Memory.Span), Encoding.UTF8.GetString(ThrowHelper.Required(retained, "Missing retained entry.").Value.Memory.Span)))
            .IsEqualTo(("latest-on-target", "unmoved-source"));
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(through);
    }

    /// <summary>Retirement journal removal is limited to source copies from the retired prefix, including when a restored prefix skips the control record.</summary>
    /// <param name="restored">Whether the retired prefix is already durable.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RetirementReclaimsOnlyRetiredGeneration(bool restored, CancellationToken token)
    {
        const string reclaimed = "a{retire}";
        const string target = "b{retire}";
        const string expired = "e{retire}";
        const string returned = "c{retire}";
        const string unknown = "d{retire}";
        const string stays = "z{retire}";
        const string ns = "cache";
        using var dir = new TempDirectory("squirix-applier-reclaim");
        var source = Guid.NewGuid();
        var group = source.ToString("N");
        await using var log = new FollowerLog(dir, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        await log.OpenSeededAsync(token);
        await using var journal = await StallableJournal.CreateAsync(dir, false, token);
        var harness = new FusedWriteHarness(dir, journal);
        var interval = new HandoffInterval(RedisHashSlot.GetSlot(reclaimed), source, Guid.NewGuid(), 1, 3, 4, null, HandoffBoundary.FromKey(ns, "m{retire}"u8));
        var through = await AppendRetiredPrefixAsync(log, interval, (reclaimed, stays), false, token);
        var old = new ReplicaEntryOrigin(source, 1);
        (string Key, ReplicaEntryOrigin Origin)[] retained = [(target, new ReplicaEntryOrigin(interval.Target, 1)), (returned, new ReplicaEntryOrigin(source, 7)), (unknown, default), (stays, old)];
        await SeedAsync(reclaimed, old);
        var deadline = harness.Clock.GetUtcNow().AddSeconds(1).UtcDateTime;
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey(ns, expired), new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("expired"), ExpiresUtc = deadline, Version = 1, ReplicaOrigin = old }, null, (true, null), token);
        harness.Clock.Advance(TimeSpan.FromSeconds(2));
        foreach (var entry in retained)
            await SeedAsync(entry.Key, entry.Origin);

        var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, group, "n1")
        {
            ReplicaGroup = source,
            SourceAuthority = new ReplicaSourceAuthority(),
            SourceRetirement = new ReplicaSourceRetirement(harness.Cache, harness.Physical),
        };
        await applier.CatchUpAsync(log, restored ? through : 2, through, token);
        await journal.ShutdownAsync();
        _ = await Assert.That(harness.ReadFrames(token).FindAll(static frame => frame.Operation == Squirix.Server.Storage.Journaling.Abstractions.JournalOperationKind.Remove)).Count().IsEqualTo(2);
        await AssertRetiredAsync(harness.Physical, reclaimed, retained, token);
        await AssertRetiredAsync(await harness.RecoverAsync(token), reclaimed, retained, token);

        ValueTask SeedAsync(string key, ReplicaEntryOrigin origin)
        {
            return harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey(ns, key), Entry("identical-value").WithReplicaOrigin(in origin), null, (true, null), token);
        }
    }

    /// <summary>An incomplete committed source prefix cannot replace a target value or resurrect a key absent from its image.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task SplitReplayKeepsTargetValueAndAbsence(CancellationToken token)
    {
        const string ns = "cache";
        const string replaced = "a{split-replay}";
        const string deleted = "b{split-replay}";
        using var dir = new TempDirectory("squirix-applier-split-replay");
        var source = Guid.NewGuid();
        var group = source.ToString("N");
        await using var log = new FollowerLog(dir, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        await log.OpenSeededAsync(token);
        await using var journal = await StallableJournal.CreateAsync(dir, false, token);
        var harness = new FusedWriteHarness(dir, journal);
        var scope = new HandoffInterval(RedisHashSlot.GetSlot(replaced), source, Guid.NewGuid(), 1, 3, 4, null, HandoffBoundary.FromKey(ns, "m{split-replay}"u8));
        var target = scope.Target.ToString("N");
        var owner = INodeLocator.Mock(MockBehavior.Strict);
        _ = owner.GetOwner(ns, replaced).Returns(target);
        _ = owner.GetOwner(ns, deleted).Returns(target);
        var fresh = new ReplicaEntryOrigin(scope.Target, 9);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey(ns, replaced), Entry("fresh-target").WithReplicaOrigin(in fresh), null, (true, null), token);
        var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, group, "n1")
        {
            Owners = owner.Object,
            ReplicaGroup = source,
            SourceAuthority = new ReplicaSourceAuthority(),
            SourceRetirement = new ReplicaSourceRetirement(harness.Cache, harness.Physical),
        };
        await applier.CatchUpAsync(log, 0, 0, token);

        var last = await AppendRetiredPrefixAsync(log, scope, (replaced, deleted), false, token, 2);
        var deferred = false;
        try
        {
            await applier.CatchUpAsync(log, 0, 2, token);
        }
        catch (ReplicaUnseededException)
        {
            deferred = true;
        }

        await AssertTargetAsync(harness.Physical);
        _ = await Assert.That(deferred).IsTrue();
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(0UL);

        _ = await Assert.That((await log.AdvanceCommitAsync(last, token)).Success).IsTrue();
        await applier.CatchUpAsync(log, 0, last, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(last);
        await AssertTargetAsync(harness.Physical);
        await journal.ShutdownAsync();
        await AssertTargetAsync(await harness.RecoverAsync(token));

        async Task AssertTargetAsync(ICacheOwner<StoredValue> memory)
        {
            var current = memory.GetEntry(new CacheKey(ns, replaced), token);
            var absent = memory.GetEntry(new CacheKey(ns, deleted), token);
            var currentValue = current == null ? null : Encoding.UTF8.GetString(current.Value.Memory.Span);
            var absentValue = absent == null ? null : Encoding.UTF8.GetString(absent.Value.Memory.Span);
            (string? Value, string? DeletedValue) expected = ("fresh-target", null);
            _ = await Assert.That((currentValue, absentValue)).IsEqualTo(expected);
            _ = await Assert.That(current?.ReplicaOrigin == fresh).IsTrue();
        }
    }

    /// <summary>One historical atomic record deletes its retained member and leaves the later target value untouched.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task AtomicReplaySkipsOnlyTheRetiredMember(CancellationToken token)
    {
        const string ns = "cache";
        const string moved = "a{atomic-replay}";
        const string retained = "z{atomic-replay}";
        using var dir = new TempDirectory("squirix-atomic-replay");
        var group = Guid.NewGuid();
        var source = group.ToString("N");
        var target = Guid.NewGuid();
        var cluster = Guid.NewGuid();
        var scope = new HandoffInterval(RedisHashSlot.GetSlot(moved), group, target, 1, 3, 4, null, HandoffBoundary.FromKey(ns, "m{atomic-replay}"u8));
        await using var journal = await StallableJournal.CreateAsync(dir, false, token);
        var storage = new FusedWriteHarness(dir, journal);
        var prior = storage.Cache;
        await prior.SetEntryAsync(NewOperationId(), new CacheKey(ns, moved), Entry("past-source"), null, (true, null), token);
        await prior.SetEntryAsync(NewOperationId(), new CacheKey(ns, retained), Entry("retained-source"), null, (true, null), token);
        var mutation = await PrepareAtomicReplayAsync(prior, (source, cluster), (ns, moved, retained), token);
        _ = await Assert.That((mutation.LogIndex, ReplicaAtomicRemove.DecodeRemoved(mutation.OutcomePayload), Encoding.UTF8.GetString(mutation.RoutingKey.Span)))
            .IsEqualTo((1UL, 2, moved));

        await using var log = new FollowerLog(dir, source, GroupComposition.Create(source), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        await log.OpenSeededAsync(token);
        var freeze = new ReplicaSourceHandoffRecord(1, cluster, new(2, 1), ReplicaSourceHandoffAction.Freeze, scope);
        var retire = new ReplicaSourceHandoffRecord(1, cluster, new(3, 1), ReplicaSourceHandoffAction.Retire, scope, 5, freeze.Position, new(9, 2), new(10, 2));
        FollowerLogEntry[] entries = [new(1, 1, mutation.CanonicalPayload), new(2, 1, ReplicaSourceHandoffCodec.Encode(freeze)), new(3, 1, ReplicaSourceHandoffCodec.Encode(retire))];
        _ = await Assert.That((await log.AppendAsync(new FollowerLogAppendRequest("n1", 1, 0, 0, 0, entries), token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(3, token)).Success).IsTrue();

        var current = INodeLocator.Mock(MockBehavior.Strict);
        _ = current.GetOwner(ns, moved).Returns(target.ToString("N"));
        _ = current.GetOwner(ns, retained).Returns(source);
        await prior.SetEntryAsync(NewOperationId(), new CacheKey(ns, moved), Entry("latest-target"), null, (true, null), token);
        var applier = new ReplicaGroupApplier(prior, NullLogger.Instance, source, "n1")
        {
            Owners = current.Object,
            ReplicaGroup = group,
            SourceAuthority = new ReplicaSourceAuthority(),
        };
        await applier.CatchUpAsync(log, 0, 3, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        var probes = (Moved: new CacheKey(ns, moved), Retained: new CacheKey(ns, retained));
        await AssertAtomicReplayValuesAsync(storage.Physical, probes, token);
        await journal.ShutdownAsync();
        await AssertAtomicReplayValuesAsync(await storage.RecoverAsync(token), probes, token);
    }

    private static async Task<PreparedReplicaMutation> PrepareAtomicReplayAsync(
        IRequestCache<StoredValue> prior,
        (string Source, Guid Cluster) group,
        (string Cache, string Moved, string Retained) keys,
        CancellationToken token)
    {
        var (source, cluster) = group;
        var (ns, moved, retained) = keys;
        var old = INodeLocator.Mock(MockBehavior.Strict);
        _ = old.GetOwner(ns, moved).Returns(source);
        _ = old.GetOwner(ns, retained).Returns(source);
        var factory = new ReplicaMutationFactory(prior, source, 1, TimeProvider.System, NullLogger.Instance)
        {
            SourceAuthority = new ReplicaSourceAuthority(),
            EntryPolicy = new ReplicaEntryPolicy(cluster),
        };
        var canonical = ReplicaAtomicRemove.ValidateKeys([retained, moved, moved]);
        var encoded = ReplicaAtomicRemove.EncodeKeys(canonical);
        var operation = NewOperationId();
        var fingerprint = ReplicaOperationFingerprints.RemoveMany(operation, ns, canonical, encoded);
        return await factory.AtomicRemovals.PrepareAsync(new ReplicaAtomicRemove.Request(operation, ns, canonical, encoded, fingerprint, old.Object), 1, token);
    }

    private static async Task AssertAtomicReplayValuesAsync(
        ICacheOwner<StoredValue> memory, (CacheKey Moved, CacheKey Retained) probes, CancellationToken token)
    {
        var remaining = memory.GetEntry(probes.Moved, token);
        _ = await Assert.That(Encoding.UTF8.GetString(remaining!.Value.Memory.Span)).IsEqualTo("latest-target");
        _ = await Assert.That(memory.GetEntry(probes.Retained, token)).IsNull();
    }

    private static async Task AssertRetiredAsync(
        ICacheOwner<StoredValue> physical, string reclaimed, (string Key, ReplicaEntryOrigin Origin)[] retained, CancellationToken token)
    {
        const string ns = "cache";
        _ = await Assert.That(physical.GetEntry(new CacheKey(ns, reclaimed), token)).IsNull();
        foreach (var (key, origin) in retained)
        {
            var entry = physical.GetEntry(new CacheKey(ns, key), token);
            _ = await Assert.That(entry).IsNotNull();
            _ = await Assert.That(entry!.ReplicaOrigin == origin).IsTrue();
            _ = await Assert.That(Encoding.UTF8.GetString(entry.Value.Memory.Span)).IsEqualTo("identical-value");
        }
    }

    private static async Task<ulong> AppendRetiredPrefixAsync(
        FollowerLog log, HandoffInterval scope, (string Moved, string Stays) keys, bool laterFreeze, CancellationToken token, ulong? committed = null)
    {
        var cluster = Guid.NewGuid();
        var factory = new ReplicaMutationFactory(new StubCache(), "n1", 1UL, TimeProvider.System, NullLogger.Instance);
        var old = factory.PrepareSet(NewOperationId(), "cache", keys.Moved, Entry("obsolete-source"), 1);
        var unmoved = factory.PrepareSet(NewOperationId(), "cache", keys.Stays, Entry("unmoved-source"), 2);
        var freeze = new ReplicaSourceHandoffRecord(1, cluster, new(3, 1), ReplicaSourceHandoffAction.Freeze, scope);
        var retire = new ReplicaSourceHandoffRecord(1, cluster, new(4, 1), ReplicaSourceHandoffAction.Retire, scope, 5, freeze.Position, new(9, 2), new(10, 2));
        FollowerLogEntry[] entries =
        [
            new(1, 1, old.CanonicalPayload),
            new(2, 1, unmoved.CanonicalPayload),
            new(3, 1, ReplicaSourceHandoffCodec.Encode(freeze)),
            new(4, 1, ReplicaSourceHandoffCodec.Encode(retire)),
        ];
        if (laterFreeze)
        {
            var returned = scope with { Target = Guid.NewGuid(), Epoch = 3, ClaimIndex = 8, AttemptIndex = 9 };
            var newer = freeze with { Position = new(5, 1), Intent = returned };
            entries = [.. entries, new(5, 1, ReplicaSourceHandoffCodec.Encode(newer))];
        }

        var append = new FollowerLogAppendRequest("n1", 1, 0, 0, 0, entries);
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
        var through = ulong.CreateChecked(entries.Length);
        _ = await Assert.That((await log.AdvanceCommitAsync(committed ?? through, token)).Success).IsTrue();
        return through;
    }

    private static string Key(ulong logIndex) => $"k{logIndex.ToString(CultureInfo.InvariantCulture)}";

    private static async Task<FollowerLog> SeedAsync(string dir, int count, CancellationToken cancellationToken)
    {
        var log = new FollowerLog(dir, GroupId, GroupComposition.Create(GroupId), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        try
        {
            await log.OpenSeededAsync(cancellationToken);
            var factory = new ReplicaMutationFactory(new StubCache(), "n1", 1UL, TimeProvider.System, NullLogger.Instance);
            var entries = new FollowerLogEntry[count];
            for (var index = 0; index < entries.Length; index++)
            {
                var logIndex = ulong.CreateChecked(index + 1);
                var key = Key(logIndex);
                entries[index] = new FollowerLogEntry(logIndex, 1UL, factory.PrepareSet(NewOperationId(), "cache", key, Entry(key), logIndex).CanonicalPayload);
            }

            var appended = await log.AppendAsync(new FollowerLogAppendRequest("n1", 1UL, 0UL, 0UL, 0UL, entries), cancellationToken);
            if (!appended.Success)
                throw new InvalidOperationException($"The group log refused the entries: {appended.RefusalCode}.");

            _ = await log.AdvanceCommitAsync(ulong.CreateChecked(count), cancellationToken);
            return log;
        }
        catch
        {
            await log.DisposeAsync();
            throw;
        }
    }

    /// <summary>Registers waiters for indexes 1..WaiterCount from several threads while one thread advances the applied index through them.</summary>
    private sealed class WaitRace
    {
        private readonly Barrier _start = new(int.CreateChecked(RegisteringThreads) + 1);
        private readonly CancellationToken _cancellationToken;
        private ulong _slots;

        internal WaitRace(ReplicaGroupApplier applier, CancellationToken cancellationToken)
        {
            Applier = applier;
            _cancellationToken = cancellationToken;
        }

        internal ReplicaGroupApplier Applier { get; }

        internal Task[] Waiters { get; } = new Task[WaiterCount];

        internal void RunAll()
        {
            var threads = new Thread[RegisteringThreads + 1];
            for (var i = 0; i < threads.Length; i++)
            {
                threads[i] = new Thread(static state =>
                {
                    if (state is WaitRace running)
                        running.Run();
                });
                threads[i].Start(this);
            }

            for (var i = 0; i < threads.Length; i++)
                threads[i].Join();
        }

        private void Run()
        {
            var slot = Interlocked.Increment(ref _slots);
            _start.SignalAndWait(_cancellationToken);
            if (slot == RegisteringThreads + 1)
            {
                for (var index = 1UL; index <= WaiterCount; index++)
                {
                    Applier.ResetTo(index);
                    if (index % 7UL == 0UL)
                        _ = Thread.Yield();
                }

                return;
            }

            for (var index = slot; index <= WaiterCount; index += RegisteringThreads)
                Waiters[index - 1UL] = Applier.WaitAppliedAsync(index, _cancellationToken);
        }
    }
}
