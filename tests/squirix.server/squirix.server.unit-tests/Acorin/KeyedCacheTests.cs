using System;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises the Acorin primary index on the owner cache contract.</summary>
public sealed class KeyedCacheTests
{
    /// <summary>The eviction mode for a parallel write test.</summary>
    public enum WritePolicy
    {
        /// <summary>No eviction policy.</summary>
        Unbounded = 0,

        /// <summary>Eviction on insertion at the entry limit.</summary>
        Capacity = 1,

        /// <summary>Eviction on a separate memory pressure signal.</summary>
        Pressure = 2,
    }

    /// <summary>A handoff keeps replica metadata and Acorin values visible through a policy owner change.</summary>
    /// <param name="policy">Whether capacity eviction is enabled.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(WritePolicy.Unbounded)]
    [Arguments(WritePolicy.Capacity)]
    public async Task HandoffPreservesValueAndReplicaVersion(WritePolicy policy, CancellationToken cancellationToken)
    {
        var source = new ReplicaEntryOrigin(Guid.NewGuid(), 11);
        var target = new ReplicaEntryOrigin(Guid.NewGuid(), 18);
        var group = source.Group.ToString();
        using var storage = PayloadStore.Create();
        var cache = new NodeCache<StoredValue>(
            TimeProvider.System, null, EvictionFor(policy), groupForKey: _ => group, payloads: storage, indexRedisSlots: true);
        var key = new CacheKey("handoff", "key");
        var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 11, DateTime.MaxValue).WithReplicaOrigin(in source);
        cache.Set(key, value, cancellationToken);

        group = target.Group.ToString();
        var beforeActivation = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(beforeActivation!.ReplicaOrigin).IsEqualTo(source);
        var moved = beforeActivation.MoveToReplica(in target);
        cache.Set(key, moved, cancellationToken);

        var read = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(read!.Value.Integer).IsEqualTo(42L);
        _ = await Assert.That(read.ReplicaOrigin).IsEqualTo(target);
        _ = await Assert.That(read.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        var count = 0;
        await foreach (var (snapshotKey, entry) in cache.EnumerateLiveAsync(cancellationToken))
        {
            count++;
            _ = await Assert.That(snapshotKey).IsEqualTo(key);
            _ = await Assert.That(entry.Value.Integer).IsEqualTo(42L);
            _ = await Assert.That(entry.ReplicaOrigin).IsEqualTo(target);
            _ = await Assert.That(entry.InheritedVersion).IsEqualTo(moved.InheritedVersion);
        }

        _ = await Assert.That(count).IsEqualTo(1);
    }

    /// <summary>Prepared keys survive conditional writes and never retire a different namespace or the new occupant.</summary>
    /// <param name="length">Length of the key in UTF-16 code units.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(16)]
    [Arguments(256)]
    public async Task MutationRetiresOnlyTheVictim(int length, CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, EvictionFor(WritePolicy.Capacity), payloads: storage);
        var key = new SlotKey("primary", new string('x', length));
        var other = new SlotKey("other", key.Key);
        var victim = FindVictim(storage.BackingStore!, key, Group(storage.BackingStore!, key));
        var first = new SlotEntry<SlotValue>(SlotValue.FromInteger(1));
        var second = new SlotEntry<SlotValue>(SlotValue.FromInteger(2));
        cache.Set(other, first, cancellationToken);
        cache.Set(victim, first, cancellationToken);
        _ = await Assert.That(cache.TryAdd(key, first, cancellationToken)).IsTrue();
        _ = await Assert.That(HasBackingRecord(storage, victim)).IsFalse();
        _ = await Assert.That(HasBackingRecord(storage, key)).IsTrue();
        _ = await Assert.That(cache.TryAdd(key, second, cancellationToken)).IsFalse();
        var mutations = cache;
        _ = await Assert.That(mutations.TryReplace(key, second, cancellationToken)).IsTrue();
        _ = await Assert.That(cache.Touch(key, TimeSpan.FromMinutes(1), cancellationToken)).IsTrue();
        _ = await Assert.That(cache.RemoveExpiration(key, cancellationToken)).IsTrue();
        await AssertPublishedAsync(cache.GetEntry(key, cancellationToken), 2, null);
        _ = await Assert.That(cache.Update(key, SlotValue.FromInteger(3), cancellationToken)).IsTrue();
        await AssertPublishedAsync(cache.GetEntry(key, cancellationToken), 3, null);
        _ = await Assert.That(cache.Remove(key, cancellationToken)).IsTrue();
        _ = await Assert.That(HasBackingRecord(storage, key)).IsFalse();
        await AssertPublishedAsync(cache.GetEntry(other, cancellationToken), 1, null);
    }

    /// <summary>UTF-8 lookups share text entries without conflating namespaces.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task Utf8AndTextReachTheSameRecord(CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: storage);
        const string key = "café 🐿";
        var first = new SlotKey("first", key);
        var second = new SlotKey("second", key);
        cache.Set(first, new SlotEntry<SlotValue>(SlotValue.FromInteger(1)), cancellationToken);
        cache.Set(second, new SlotEntry<SlotValue>(SlotValue.FromInteger(2)), cancellationToken);

        var utf8 = new SlotUtf8Key(Encoding.UTF8.GetBytes(key), 0);
        _ = await Assert.That(cache.GetValueUtf8(first.Namespace, in utf8, cancellationToken).Value.Integer).IsEqualTo(1L);
        _ = await Assert.That(cache.GetValueUtf8(second.Namespace, in utf8, cancellationToken).Value.Integer).IsEqualTo(2L);
        _ = await Assert.That(cache.Remove(first, cancellationToken)).IsTrue();
        _ = await Assert.That(cache.GetValueUtf8(first.Namespace, in utf8, cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(second, cancellationToken).Value.Integer).IsEqualTo(2L);
    }

    /// <summary>A lookup shares the rented key buffer across routing and lookup, including expiry.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task LongTextAndUtf8LookupsShareDeadline(CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var clock = new FakeTimeProvider();
        var cache = new NodeCache<SlotValue>(clock, null, payloads: storage);
        var key = new SlotKey("lookup", new string('é', 256));
        var utf8 = new SlotUtf8Key(Encoding.UTF8.GetBytes(key.Key), key.GetHashCode());
        var duration = TimeSpan.FromSeconds(1);
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromInteger(7), expiration: duration), cancellationToken);

        _ = await Assert.That(cache.GetValue(key, cancellationToken).Value.Integer).IsEqualTo(7L);
        _ = await Assert.That(cache.GetValueUtf8(key.Namespace, in utf8, cancellationToken).Value.Integer).IsEqualTo(7L);
        clock.Advance(duration);
        _ = await Assert.That(cache.GetValueUtf8(key.Namespace, in utf8, cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(key, cancellationToken).Found).IsFalse();
    }

    /// <summary>Expiry and reclamation cannot restore an older version of a large value.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ReclamationKeepsNewerDeadline(CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var clock = new FakeTimeProvider();
        var cache = new NodeCache<SlotValue>(clock, null, payloads: storage);
        var key = new SlotKey("versions", "large");
        var removed = new SlotKey("versions", "expired");
        var first = new SlotEntry<SlotValue>(SlotValue.FromBinary(new byte[64 << 10]), expiration: TimeSpan.FromSeconds(1));
        cache.Set(key, first, cancellationToken);
        cache.Set(removed, first, cancellationToken);
        var backing = storage.BackingStore!;
        backing.Flush();
        var bytes = new byte[64 << 10];
        bytes[^1] = 99;
        var deadline = clock.GetUtcNow().UtcDateTime.AddMinutes(1);
        var next = new SlotEntry<SlotValue>(SlotValue.FromBinary(bytes), 2, deadline);
        var result = backing.Compact(
            0,
            (path, options) =>
            {
                cache.Set(key, next, cancellationToken);
                clock.Advance(TimeSpan.FromSeconds(2));
                _ = cache.RemoveExpired();
                backing.Flush();
                return File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
            },
            false,
            true);

        _ = await Assert.That(result.Published).IsTrue();
        _ = await Assert.That(cache.GetValue(removed, cancellationToken).Found).IsFalse();
        var entry = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(entry?.Version).IsEqualTo(2L);
        _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(deadline);
        _ = await Assert.That(entry!.Value.Memory.Span.SequenceEqual(bytes)).IsTrue();
        clock.Advance(TimeSpan.FromMinutes(1));
        _ = await Assert.That(cache.GetValue(key, cancellationToken).Found).IsFalse();
    }

    /// <summary>Ordinary SETs in different Acorin groups can publish independently.</summary>
    /// <param name="withTtl">Whether both writes use a deadline.</param>
    /// <param name="overwrite">Whether the keys are already present.</param>
    /// <param name="policy">The eviction policy to exercise.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false, false, WritePolicy.Unbounded)]
    [Arguments(true, false, WritePolicy.Unbounded)]
    [Arguments(false, true, WritePolicy.Unbounded)]
    [Arguments(true, true, WritePolicy.Unbounded)]
    [Arguments(false, false, WritePolicy.Capacity)]
    [Arguments(true, false, WritePolicy.Capacity)]
    [Arguments(false, false, WritePolicy.Pressure)]
    [Arguments(true, false, WritePolicy.Pressure)]
    public async Task IndependentSetsPublish(bool withTtl, bool overwrite, WritePolicy policy, CancellationToken cancellationToken)
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore;
        _ = await Assert.That(store).IsNotNull();
        var evict = policy == WritePolicy.Capacity;
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, EvictionFor(policy), payloads: payloads);
        var first = new SlotKey("parallel", "first");
        var firstGroup = Group(store!, first);
        var second = evict ? FindOtherEvictionGroup(store!, first) : FindOtherGroup(store!, firstGroup);
        var (firstVictim, secondVictim) = SelectVictims(store!, first, second, firstGroup, evict);
        if (evict || overwrite)
            SeedWrites(cache, evict ? firstVictim : first, evict ? secondVictim : second, cancellationToken);

        DateTime? deadline = withTtl ? TimeProvider.System.GetUtcNow().UtcDateTime.AddMinutes(5) : null;
        using var barrier = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store!.ResidentWriteLocked = group =>
        {
            if (group != firstGroup)
                return;
            _ = entered.TrySetResult();
            barrier.Wait(cancellationToken);
        };

        Task? secondWrite = null;
        var firstWrite = StartWriteAsync(() => cache.Set(first, new SlotEntry<SlotValue>(SlotValue.FromInteger(11), expiresUtc: deadline), cancellationToken), cancellationToken);
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
            secondWrite = StartWriteAsync(() => cache.Set(second, new SlotEntry<SlotValue>(SlotValue.FromInteger(22), expiresUtc: deadline), cancellationToken), cancellationToken);
            await secondWrite.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
            _ = await Assert.That(firstWrite.IsCompleted).IsFalse();
            await AssertPublishedAsync(cache.GetEntry(second, cancellationToken), 22, deadline);
            if (evict)
                _ = await Assert.That(cache.GetValue(secondVictim, cancellationToken).Found).IsFalse();
        }
        finally
        {
            barrier.Set();
            await firstWrite;
            if (secondWrite != null)
                await secondWrite;
            store.ResidentWriteLocked = null;
        }

        await AssertPublishedAsync(cache.GetEntry(first, cancellationToken), 11, deadline);
        if (evict)
        {
            _ = await Assert.That(cache.GetValue(firstVictim, cancellationToken).Found).IsFalse();
            _ = await Assert.That(cache.EntryCount).IsEqualTo(2);
        }

        return;

        static Task StartWriteAsync(Action write, CancellationToken cancellationToken)
        {
            return Task.Factory.StartNew(write, cancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }
    }

    /// <summary>The node lists due entries across distinct groups in deadline order.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ListsDeadlinesAcrossGroups(CancellationToken cancellationToken)
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        var clock = new FakeTimeProvider();
        var cache = new NodeCache<SlotValue>(clock, null, expiry: DeadlineAuthority.CommittedRecords, payloads: payloads);
        var late = new SlotKey("parallel", "first");
        var early = FindOtherGroup(store, Group(store, late));
        cache.Set(late, new SlotEntry<SlotValue>(SlotValue.FromInteger(1), expiration: TimeSpan.FromSeconds(2)), cancellationToken);
        cache.Set(early, new SlotEntry<SlotValue>(SlotValue.FromInteger(2), expiration: TimeSpan.FromSeconds(1)), cancellationToken);
        clock.Advance(TimeSpan.FromSeconds(3));
        var now = clock.GetUtcNow().UtcDateTime;

        var first = cache.ListExpired(now, 1, static _ => true);
        _ = await Assert.That(first.Count).IsEqualTo(1);
        _ = await Assert.That(first[0]).IsEqualTo(early);

        var both = cache.ListExpired(now, 2, static _ => true);
        _ = await Assert.That(both.Count).IsEqualTo(2);
        _ = await Assert.That(both[0]).IsEqualTo(early);
        _ = await Assert.That(both[1]).IsEqualTo(late);
    }

    /// <summary>A read returns the value and version published by the same concurrent write.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task ReadKeepsValueAndVersionTogether(CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: storage);
        var key = SlotKey.Default("key");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromInteger(1)), cancellationToken);
        var context = new ReadContext(cache, key, cancellationToken);
        Parallel.Invoke(context.Write, context.Read);
        var last = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(last?.Version).IsEqualTo(1000L);
        _ = await Assert.That(last?.Value.Integer).IsEqualTo(1000L);
    }

    /// <summary>Successive reads share the same bytes and an earlier response survives key replacement.</summary>
    /// <param name="length">The stored binary value length.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(4096)]
    [Arguments(131072)]
    public async Task ReadSharesPublishedBytes(int length, CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: storage);
        var key = SlotKey.Default("key");
        var original = new byte[length];
        original.AsSpan().Fill(71);
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromBinary(original)), cancellationToken);

        var first = cache.GetValue(key, cancellationToken).Value.Memory;
        var second = cache.GetValue(key, cancellationToken).Value.Memory;
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromBinary(new byte[length])), cancellationToken);
        var replacement = cache.GetValue(key, cancellationToken).Value.Memory;
        _ = cache.Remove(key, cancellationToken);

        var shared = MemoryMarshal.TryGetArray(first, out var firstArray) &&
            MemoryMarshal.TryGetArray(second, out var secondArray) && firstArray.Equals(secondArray);
        _ = await Assert.That(shared).IsTrue();
        _ = await Assert.That(first.Span.SequenceEqual(original)).IsTrue();
        _ = await Assert.That(replacement.Length).IsEqualTo(length);
        _ = await Assert.That(replacement.Span.IndexOfAnyExcept(byte.MinValue)).IsEqualTo(-1);
    }

    /// <summary>A resident fallback is invisible until its slot contains the final value.</summary>
    [Test]
    public async Task ResidentInsertPublishesCompletedSlot()
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), 0, true);
        var slots = new SlotDirectory<SlotValue>();
        using var index = new KeyedSlotIndex<SlotValue>(storage, slots, new Lock(), TimeProvider.System);
        var key = SlotKey.Default("resident");
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var entry = new CacheEntryRead<SlotValue>(default, 1, null, null);
        var node = slots.Add(key, key.GetHashCode(), in entry, null, null, out _);
        var value = index.PrepareValue(in node, key, SlotValue.FromInteger(42), false, out var revision, default);
        var before = index.Read(in lookup, out _, out _);

        node.WriteValue(key, value);
        index.CompleteWrite(in node, key, value, revision);
        var after = index.Read(in lookup, out var read, out _);

        _ = await Assert.That(before).IsEqualTo(CacheReadOutcome.Absent);
        _ = await Assert.That(after).IsEqualTo(CacheReadOutcome.Present);
        _ = await Assert.That(read.Value.Integer).IsEqualTo(42L);
    }

    /// <summary>A new deletion cannot defer queued work, even when no more writes arrive.</summary>
    [Test]
    public async Task DeferredDeletesRetryWithoutWrites()
    {
        var clock = new FakeTimeProvider();
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(clock, null, payloads: storage);
        var first = SlotKey.Default("first");
        var engine = storage.BackingStore!;
        var second = FindKeyInSameGroup(engine, first);
        var value = new SlotEntry<SlotValue>(SlotValue.FromText("backed"));
        cache.Set(first, value, CancellationToken.None);
        cache.Set(second, value, CancellationToken.None);

        engine.Flush();
        engine.BeforeHeadPublication = static () => throw new IOException("Injected tombstone failure.");
        _ = await Assert.That(cache.Remove(first, CancellationToken.None)).IsTrue();
        clock.Advance(TimeSpan.FromMilliseconds(750));
        _ = await Assert.That(cache.Remove(second, CancellationToken.None)).IsTrue();
        _ = await Assert.That(HasBackingRecord(storage, first)).IsTrue();
        _ = await Assert.That(HasBackingRecord(storage, second)).IsTrue();

        engine.BeforeHeadPublication = null;
        clock.Advance(TimeSpan.FromMilliseconds(250));
        _ = await Assert.That(HasBackingRecord(storage, first)).IsFalse();
        _ = await Assert.That(HasBackingRecord(storage, second)).IsFalse();
    }

    private static AdmissionBounds? EvictionFor(WritePolicy policy) => policy switch
    {
        WritePolicy.Capacity => new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo },
        WritePolicy.Pressure => new AdmissionBounds { EvictOnMemoryPressure = true },
        _ => null,
    };

    private static bool HasBackingRecord(PayloadStore storage, SlotKey key)
    {
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new KeyedSlotIndex<SlotValue>.EncodedKey(in lookup, stackalloc byte[256]);
        return storage.TryReadKeyedHeader(encoded.Bytes, []);
    }

    private static async Task AssertPublishedAsync(SlotEntry<SlotValue>? entry, long value, DateTime? deadline)
    {
        _ = await Assert.That(entry?.Value.Integer).IsEqualTo(value);
        _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(deadline);
    }

    private static void SeedWrites(NodeCache<SlotValue> cache, SlotKey first, SlotKey second, CancellationToken cancellationToken)
    {
        cache.Set(first, new SlotEntry<SlotValue>(SlotValue.FromInteger(1)), cancellationToken);
        cache.Set(second, new SlotEntry<SlotValue>(SlotValue.FromInteger(2)), cancellationToken);
    }

    private static SlotKey FindOtherGroup(MemoryStore store, int firstGroup)
    {
        for (var i = 0; i < 256; i++)
        {
            var key = new SlotKey("parallel", i.ToString(CultureInfo.InvariantCulture));
            if (Group(store, key) != firstGroup)
                return key;
        }

        throw new InvalidOperationException("No second group found.");
    }

    private static SlotKey FindKeyInSameGroup(MemoryStore store, SlotKey first)
    {
        var expected = Group(store, first);
        for (var i = 0; i < 4096; i++)
        {
            var key = new SlotKey(first.Namespace, i.ToString(CultureInfo.InvariantCulture));
            if (Group(store, key) == expected)
                return key;
        }

        throw new InvalidOperationException("No second key in the retirement group found.");
    }

    private static (SlotKey First, SlotKey Second) SelectVictims(MemoryStore store, SlotKey first, SlotKey second, int pausedGroup, bool evict) =>
        evict ? (FindVictim(store, first, pausedGroup), FindVictim(store, second, pausedGroup)) : default;

    private static SlotKey FindVictim(MemoryStore store, SlotKey key, int pausedGroup)
    {
        var targetGroup = Group(store, key);
        for (var i = 0; i < 256; i++)
        {
            var candidate = new SlotKey(key.Namespace, i.ToString(CultureInfo.InvariantCulture));
            var group = Group(store, candidate);
            if (group != targetGroup && group != pausedGroup)
                return candidate;
        }

        throw new InvalidOperationException("No victim in an independent backing group found.");
    }

    private static SlotKey FindOtherEvictionGroup(MemoryStore store, SlotKey first)
    {
        var mask = store.GroupCount - 1;
        var firstGroup = Group(store, first);
        var scope = HashCode.Combine(first.Namespace, string.Empty) & mask;
        for (var i = 0; i < 256; i++)
        {
            var key = new SlotKey("parallel" + i.ToString(CultureInfo.InvariantCulture), "second");
            if (Group(store, key) != firstGroup && (HashCode.Combine(key.Namespace, string.Empty) & mask) != scope)
                return key;
        }

        throw new InvalidOperationException("No independent eviction group found.");
    }

    private static int Group(MemoryStore store, SlotKey key)
    {
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new KeyedSlotIndex<SlotValue>.EncodedKey(in lookup, stackalloc byte[64]);
        return MemoryStore.OwnedRecords.GroupFor(store, encoded.Bytes);
    }

    private sealed class ReadContext
    {
        private readonly NodeCache<SlotValue> _cache;
        private readonly SlotKey _key;
        private readonly CancellationToken _cancellationToken;

        internal ReadContext(NodeCache<SlotValue> cache, SlotKey key, CancellationToken cancellationToken)
        {
            _cache = cache;
            _key = key;
            _cancellationToken = cancellationToken;
        }

        internal void Write()
        {
            for (var version = 2; version <= 1000; version++)
                _cache.Set(_key, new SlotEntry<SlotValue>(SlotValue.FromInteger(version), version), _cancellationToken);
        }

        internal void Read()
        {
            for (var read = 0; read < 1000; read++)
            {
                var entry = _cache.GetEntry(_key, _cancellationToken);
                if (entry == null || entry.Value.Integer != entry.Version)
                    throw new InvalidOperationException("A read combined metadata and value from different writes.");
            }
        }
    }
}
