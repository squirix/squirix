using System;
using System.Buffers.Binary;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// A JSON value is accounted as the walk of the stored entry would measure it on every path that already knows the encoded entry length:
/// the durable write chain, the replicated apply, and the recovery of the journal and of a snapshot.
/// </summary>
public sealed class KnownEntryLengthTests : IsolatedStorageTestBase
{
    private const string CacheName = "cache";
    private static readonly JsonElement Replacement = JsonElement.Parse("""[{"k":"a much longer replacement value"},[1,2,3],"tail"]""");

    private static readonly JsonElement Tree = JsonElement.Parse("""{"a":[1,"x",true,null,{"b":2.5}],"name":"héllo","e":{}}""");

    private readonly Meter _testMeter = new("test");

    /// <inheritdoc />
    protected override string TempDirectoryName => "squirix-known-entry-length";

    /// <summary>A decoded payload reports the length of the entry as stored with the deadline of the record, whatever deadline fields the payload holds.</summary>
    [Test]
    public async Task DecodedPayloadReportsStoredLength()
    {
        var deadline = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var withDeadline = JournalEntryPayloadKit.Encode(new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), 3, deadline, null, Tags()));
        var withoutDeadline = JournalEntryPayloadKit.Encode(new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), 3, null, null, Tags()));
        var relative = WithExpiration(withoutDeadline, 1);
        var both = WithExpiration(withDeadline, 9);

        foreach (var (payload, ticks) in new[]
                 {
                     (withDeadline, 0L), (withDeadline, deadline.Ticks), (withoutDeadline, 0L), (withoutDeadline, deadline.Ticks),
                     (withDeadline, deadline.AddTicks(1).Ticks),
                     (relative, 0L), (relative, deadline.Ticks), (both, 0L), (both, deadline.Ticks),
                 })
        {
            var isDecoded = JournalEntryPayload.TryDecodeWithDeadline<object?>(payload, ticks, out var entry, out var length);

            _ = await Assert.That(isDecoded).IsTrue();
            _ = await Assert.That(length).IsEqualTo(PreparedJournalEntryBase.MeasureEncodedLength(entry!));
            _ = await Assert.That(entry!.ExpiresUtc).IsEqualTo(ticks == 0 ? null : new DateTime(ticks, DateTimeKind.Utc));
            _ = await Assert.That(entry.Expiration).IsNull();
            _ = await Assert.That(entry.Version).IsEqualTo(3L);
            var entryTags = await Assert.That<FrozenDictionary<string, string>>(entry.Tags).IsNotNull();
            foreach (var tag in Tags())
                _ = await Assert.That(entryTags[tag.Key]).IsEqualTo(tag.Value);
            var json = (await Assert.That(entry.Value).IsTypeOf<JsonUtf8Value>())!;
            await SequenceAssert.EqualAsync(JsonValueKit.Create(Tree.GetRawText()).Bytes.ToArray(), json.Bytes.ToArray());
        }

        var padded = new byte[withDeadline.Length + 1];
        withDeadline.CopyTo(padded, 0);
        _ = await Assert.That(JournalEntryPayload.TryDecodeWithDeadline<object?>(padded, deadline.Ticks, out _, out var paddedLength)).IsTrue();
        _ = await Assert.That(paddedLength).IsNull();
    }

    /// <summary>
    /// An object with duplicate property names keeps them when it is decoded, so the replicated apply stores, journals and accounts the entry the
    /// leader encoded.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DuplicatePropertyNamesAreKept(CancellationToken cancellationToken)
    {
        var clock = JournalReplayKit.CreateWriteClock(TimeSpan.Zero);
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var persistence = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 1 };
        var duplicated = JsonElement.Parse("""{"a":1,"b":"some text","a":2}""");
        var leader = TestCache.CreateStoredValue(clock);
        var leaderCache = new RequestCacheAdapter<StoredValue>(leader);
        var factory = new ReplicaMutationFactory(leaderCache, "g1", 1UL, clock, NullLogger.Instance);
        var records = new List<ReplicaLogRecord>();
        var nodeCacheEntry = new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(duplicated).Bytes), 2, null, null, Tags());
        await LeaderAppliesAsync(leaderCache, records, factory.PrepareSet("op-1", CacheName, "dup", nodeCacheEntry, 1UL), cancellationToken);

        long accounted;
        long walked;
        await using (var chain = await Chain.OpenAsync(persistence, clock, cancellationToken))
        {
            foreach (var record in records)
                await ReplicaCacheApplier.ApplyAsync(chain.Cache, in record, cancellationToken);

            var stored = chain.Physical.GetEntry(new CacheKey(CacheName, "dup"), cancellationToken);
            _ = await Assert.That(stored!.Value.Kind).IsEqualTo(StoredValueKind.Json);
            _ = await Assert.That(Encoding.UTF8.GetString(stored.Value.Bytes)).IsEqualTo("""{"a":1,"b":"some text","a":2}""");
            accounted = BytesOf(chain.Physical);
            walked = await WalkedBytesAsync(chain.Physical, estimator, cancellationToken);
        }

        var recovered = await new JournalReplayKit(Dir).RecoverAsync<StoredValue>(clock, cancellationToken);

        _ = await Assert.That(accounted).IsEqualTo(walked);
        _ = await Assert.That(BytesOf(recovered)).IsEqualTo(walked);
    }

    /// <summary>Set, add, update, touch and expiration removal through the durable chain account the walked bytes, and the journal recovers the same bytes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DurableChainAccountsWalkedBytes(CancellationToken cancellationToken)
    {
        var clock = JournalReplayKit.CreateWriteClock(TimeSpan.Zero);
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var persistence = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 1 };
        long accounted;
        long walked;
        int count;
        await using (var chain = await Chain.OpenAsync(persistence, clock, cancellationToken))
        {
            var cache = chain.Cache;
            var deadline = clock.GetUtcNow().UtcDateTime.AddHours(1);
            await cache.SetEntryAsync(
                string.Empty,
                new CacheKey(CacheName, "plain"),
                new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes)),
                null,
                cancellationToken);
            await cache.SetEntryAsync(
                string.Empty,
                new CacheKey(CacheName, "tagged"),
                new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), 3, deadline, null, Tags()),
                null,
                cancellationToken);
            await cache.SetEntryAsync(
                string.Empty,
                new CacheKey(CacheName, "relative"),
                new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), expiration: TimeSpan.FromMinutes(5)),
                null,
                cancellationToken);
            _ = await cache.TryAddEntryAsync(
                string.Empty,
                new CacheKey(CacheName, "added"),
                new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), 1, deadline, null, Tags()),
                cancellationToken);
            _ = await cache.TryAddEntryAsync(
                string.Empty,
                new CacheKey(CacheName, "added-relative"),
                new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), expiration: TimeSpan.FromMinutes(5)),
                cancellationToken);
            _ = await cache.TryAddEntryAsync(
                string.Empty,
                new CacheKey(CacheName, "added"),
                new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Replacement).Bytes)),
                cancellationToken);
            _ = await cache.UpdateAsync(string.Empty, new CacheKey(CacheName, "tagged"), StoredValue.FromJson(JsonUtf8Value.FromElement(Replacement).Bytes), cancellationToken);
            _ = await cache.TouchAsync(string.Empty, new CacheKey(CacheName, "plain"), TimeSpan.FromHours(2), cancellationToken);
            _ = await cache.RemoveExpirationAsync(string.Empty, new CacheKey(CacheName, "added"), cancellationToken);
            accounted = BytesOf(chain.Physical);
            walked = await WalkedBytesAsync(chain.Physical, estimator, cancellationToken);
            count = CountOf(chain.Physical);
        }

        var recovered = await new JournalReplayKit(Dir).RecoverAsync<StoredValue>(clock, cancellationToken);

        _ = await Assert.That(count).IsEqualTo(5);
        _ = await Assert.That(accounted).IsEqualTo(walked);
        _ = await Assert.That(CountOf(recovered)).IsEqualTo(count);
        _ = await Assert.That(BytesOf(recovered)).IsEqualTo(walked);
    }

    /// <summary>A matching deadline avoids the extra entry allocation required to replace a deadline.</summary>
    [Test]
    public async Task MatchingDeadlineAvoidsAllocation()
    {
        const int iterations = 256;
        var deadline = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var replacementTicks = deadline.AddTicks(1).Ticks;
        var payload = JournalEntryPayloadKit.Encode(new NodeCacheEntry<StoredValue>(StoredValue.FromText("value"), 3, deadline));
        for (var i = 0; i < iterations; i++)
        {
            _ = JournalEntryPayload.TryDecodeWithDeadline<object?>(payload, deadline.Ticks, out var matching, out _);
            _ = JournalEntryPayload.TryDecodeWithDeadline<object?>(payload, replacementTicks, out var replacement, out _);
            GC.KeepAlive(matching);
            GC.KeepAlive(replacement);
        }

        // No await or assertion runs within either same-thread allocation interval.
        var start = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < iterations; i++)
        {
            _ = JournalEntryPayload.TryDecodeWithDeadline<object?>(payload, deadline.Ticks, out var entry, out _);
            GC.KeepAlive(entry);
        }

        var matchingBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        start = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < iterations; i++)
        {
            _ = JournalEntryPayload.TryDecodeWithDeadline<object?>(payload, replacementTicks, out var entry, out _);
            GC.KeepAlive(entry);
        }

        var replacementBytes = GC.GetAllocatedBytesForCurrentThread() - start;
        _ = await Assert.That(matchingBytes).IsLessThan(replacementBytes);
    }

    /// <summary>A replicated record, applied the way the leader and a follower apply it, accounts the walked bytes and journals the entry it decoded.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplicaApplyAccountsWalkedBytes(CancellationToken cancellationToken)
    {
        var clock = JournalReplayKit.CreateWriteClock(TimeSpan.Zero);
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var persistence = new PersistenceOptions { DataDir = Dir, JournalMaxSegmentMb = 1 };
        var leader = TestCache.CreateStoredValue(clock);
        var leaderCache = new RequestCacheAdapter<StoredValue>(leader);
        var factory = new ReplicaMutationFactory(leaderCache, "g1", 1UL, clock, NullLogger.Instance);
        var deadline = clock.GetUtcNow().UtcDateTime.AddHours(1);
        var records = new List<ReplicaLogRecord>();
        var index = 1UL;
        await LeaderAppliesAsync(
            leaderCache,
            records,
            factory.PrepareSet("op-1", CacheName, "plain", new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes)), index++),
            cancellationToken);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), 3, deadline, null, Tags());
        await LeaderAppliesAsync(leaderCache, records, factory.PrepareSet("op-2", CacheName, "tagged", entry, index++), cancellationToken);
        var nodeCacheEntry = new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), expiration: TimeSpan.FromMinutes(5));
        await LeaderAppliesAsync(leaderCache, records, factory.PrepareSet("op-3", CacheName, "relative", nodeCacheEntry, index++), cancellationToken);
        var cacheEntry = new NodeCacheEntry<StoredValue>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes), 1, deadline);
        await LeaderAppliesAsync(leaderCache, records, await factory.PrepareTryAddAsync("op-4", CacheName, "added", cacheEntry, index++, cancellationToken), cancellationToken);
        await LeaderAppliesAsync(
            leaderCache,
            records,
            await factory.PrepareUpdateAsync("op-5", CacheName, "tagged", StoredValue.FromJson(JsonUtf8Value.FromElement(Replacement).Bytes), index++, cancellationToken),
            cancellationToken);
        await LeaderAppliesAsync(
            leaderCache,
            records,
            await factory.PrepareTouchAsync("op-6", CacheName, "plain", TimeSpan.FromHours(2), index, cancellationToken),
            cancellationToken);

        long accounted;
        long walked;
        await using (var chain = await Chain.OpenAsync(persistence, clock, cancellationToken))
        {
            foreach (var record in records)
                await ReplicaCacheApplier.ApplyAsync(chain.Cache, in record, cancellationToken);

            accounted = BytesOf(chain.Physical);
            walked = await WalkedBytesAsync(chain.Physical, estimator, cancellationToken);
            _ = await Assert.That(CountOf(chain.Physical)).IsEqualTo(4);
        }

        var recovered = await new JournalReplayKit(Dir).RecoverAsync<StoredValue>(clock, cancellationToken);

        _ = await Assert.That(accounted).IsEqualTo(walked);
        _ = await Assert.That(BytesOf(recovered)).IsEqualTo(walked);
    }

    /// <summary>A snapshot entry reports the encoded length of the entry it holds, and replaying it accounts the walked bytes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SnapshotRecoveryAccountsWalkedBytes(CancellationToken cancellationToken)
    {
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var deadline = new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        (CacheKey Key, NodeCacheEntry<object?> Entry)[] items =
        [
            (new CacheKey(CacheName, "plain"), new NodeCacheEntry<object?>(StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes))),
            (new CacheKey(CacheName, "tagged"), new NodeCacheEntry<object?>(StoredValue.FromJson(JsonUtf8Value.FromElement(Replacement).Bytes), 2, deadline, null, Tags())),
        ];
        var writer = StoreFactory.CreateWriter(new PersistenceOptions { DataDir = Dir });
        var path = await writer.WriteAsync(1, items, [], cancellationToken);

        var loaded = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(path, null, cancellationToken);

        var replayed = TestCache.CreateStoredValue(TimeProvider.System);
        long expected = 0;
        for (var i = 0; i < loaded.Entries.Count; i++)
        {
            var (key, entry) = loaded.Entries[i];
            var length = loaded.EncodedLengths[i];
            _ = await Assert.That(length).IsEqualTo(PreparedJournalEntryBase.MeasureEncodedLength(entry));
            await replayed.InsertRecoveryAsync(key, entry, cancellationToken, length);
            expected += estimator.EstimateBytes(key, entry, false);
        }

        _ = await Assert.That(loaded.Entries.Count).IsEqualTo(items.Length);
        _ = await Assert.That(BytesOf(replayed)).IsEqualTo(expected);
    }

    /// <summary>A hint that is shorter or longer than the entry really encodes to is replaced by the measured length, and the frame is whole.</summary>
    [Test]
    public async Task WrongHintFallsBackToMeasuredLength()
    {
        var entry = new NodeCacheEntry<StoredValue>(
            StoredValue.FromJson(JsonUtf8Value.FromElement(Tree).Bytes),
            3,
            new DateTime(2030, 1, 1, 0, 0, 0, DateTimeKind.Utc),
            null,
            Tags());
        var measured = PreparedJournalEntryBase.MeasureEncodedLength(entry);

        foreach (var hint in new[] { measured - 5, measured + 5, 1 })
        {
            var prepared = JournalEntryPayload.PrepareEncode(entry, hint);
            using var payload = JournalEntryPayload.Encode(in prepared);

            _ = await Assert.That(payload.Memory.Length).IsEqualTo(measured);
            var isDecoded = JournalEntryPayload.TryDecode<StoredValue>(payload.Memory.Span, out var decoded, out var bytesRead);
            _ = await Assert.That(isDecoded).IsTrue();
            _ = await Assert.That(bytesRead).IsEqualTo(measured);
            _ = await Assert.That(PreparedJournalEntryBase.MeasureEncodedLength(decoded!)).IsEqualTo(measured);
        }
    }

    /// <inheritdoc />
    protected override void DisposeManaged()
    {
        _testMeter.Dispose();
        base.DisposeManaged();
    }

    private static long BytesOf(ICacheStats stats) => stats.EstimatedBytes;

    private static int CountOf(ICacheStats stats) => stats.EntryCount;

    private static async Task LeaderAppliesAsync(
        RequestCacheAdapter<StoredValue> cache,
        List<ReplicaLogRecord> records,
        PreparedReplicaMutation prepared,
        CancellationToken cancellationToken)
    {
        var record = ReplicaLogCodec.DecodeBorrowed(prepared.CanonicalPayload) ??
                     ThrowHelper.Throw<ReplicaLogRecord>(new InvalidOperationException("The prepared record must decode."));
        await ReplicaCacheApplier.ApplyAsync(cache, in record, cancellationToken);
        records.Add(record);
    }

    private static FrozenDictionary<string, string> Tags() =>
        new Dictionary<string, string>(StringComparer.Ordinal) { ["tenant"] = "t1", ["tier"] = "gold" }.ToFrozenDictionary(StringComparer.Ordinal);

    private static async Task<long> WalkedBytesAsync(ICacheOwner<StoredValue> cache, AdmissionSizeEstimator<StoredValue> estimator, CancellationToken cancellationToken)
    {
        long sum = 0;
        await foreach (var (key, entry) in cache.EnumerateLiveAsync(cancellationToken))
            sum += estimator.EstimateBytes(key, entry, false);

        return sum;
    }

    /// <summary>Turns on the relative-expiration field of an encoded entry and inserts its value; the field sits after the deadline field.</summary>
    /// <param name="payload">The encoded entry.</param>
    /// <param name="flagIndex">The index of the relative-expiration flag byte.</param>
    /// <returns>The encoded entry with a relative expiration.</returns>
    private static byte[] WithExpiration(byte[] payload, int flagIndex)
    {
        var result = new byte[payload.Length + sizeof(long)];
        payload.AsSpan(0, flagIndex).CopyTo(result);
        result[flagIndex] = 1;
        BinaryPrimitives.WriteInt64LittleEndian(result.AsSpan(flagIndex + 1), TimeSpan.FromMinutes(1).Ticks);
        payload.AsSpan(flagIndex + 1).CopyTo(result.AsSpan(flagIndex + 1 + sizeof(long)));
        return result;
    }

    /// <summary>The local write chain of a persistent host over a physical cache: payload preparation, journal logging, client cache.</summary>
    [Immutable]
    private sealed class Chain : IAsyncDisposable
    {
        private readonly IJournalCoordinator _journal;
        private readonly Ledger _manifestStore;

        private Chain(Ledger manifestStore, IJournalCoordinator journal, ICacheOwner<StoredValue> physical, JournalPayloadPrepareCacheDecorator<StoredValue> cache)
        {
            _manifestStore = manifestStore;
            _journal = journal;
            Physical = physical;
            Cache = cache;
        }

        internal JournalPayloadPrepareCacheDecorator<StoredValue> Cache { get; }

        internal ICacheOwner<StoredValue> Physical { get; }

        public async ValueTask DisposeAsync()
        {
            await _journal.DisposeAsync();
            _manifestStore.Dispose();
        }

        internal static async Task<Chain> OpenAsync(PersistenceOptions persistence, FakeTimeProvider clock, CancellationToken cancellationToken)
        {
            var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
            var journal = JournalCoordinatorFactory.Create(
                persistence,
                await manifestStore.ReadCurrentOrDefaultAsync(cancellationToken),
                manifestStore,
                new AsyncManualResetEvent(true),
                NullLoggerFactory.Instance,
                clock,
                out _);
            var physical = TestCache.CreateStoredValue(clock);
            var logging = new JournalLoggingCacheDecorator<StoredValue>(
                new RequestCacheAdapter<StoredValue>(physical),
                journal,
                new DurableMutationExecutor(journal, NullLogger<DurableMutationExecutor>.Instance),
                clock,
                physical.RawReader);
            return new Chain(manifestStore, journal, physical, new JournalPayloadPrepareCacheDecorator<StoredValue>(logging));
        }
    }
}
