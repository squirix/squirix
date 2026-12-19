using System;
using System.Buffers.Binary;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Verifies that a direct Acorin read keeps ownership of the returned record.</summary>
public sealed class OwnedRecordTests
{
    /// <summary>A later write or removal cannot overwrite the bytes already returned to the reader.</summary>
    [Test]
    public async Task RecordSurvivesReplacementAndRemoval()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "records"), 64, 128L << 20, 1);
            store.Set("key"u8, "before"u8);
            var previous = MemoryStore.OwnedRecords.Read(store, "key"u8, 0);
            var reread = MemoryStore.OwnedRecords.Read(store, "key"u8, 0);
            _ = await Assert.That(ReferenceEquals(previous.Array, reread.Array)).IsTrue();
            store.Set("key"u8, "latest"u8);
            var replacement = MemoryStore.OwnedRecords.Read(store, "key"u8, 0);
            store.Remove("key"u8);

            _ = await Assert.That(previous.AsSpan().SequenceEqual("before"u8)).IsTrue();
            _ = await Assert.That(replacement.AsSpan().SequenceEqual("latest"u8)).IsTrue();
            _ = await Assert.That(MemoryStore.OwnedRecords.Read(store, "key"u8, 0).Array).IsNull();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Header probes do not publish the value or force allocation on the next equal-size write.</summary>
    /// <param name="length">Payload length in bytes.</param>
    [Test]
    [Arguments(4096)]
    [Arguments(65536)]
    public async Task PrefixAllowsBufferReuse(int length)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var engine = storage.BackingStore!;

        // Warm the complete prefix and overwrite cycle before counting managed allocations.
        _ = MeasureOverwrites(engine, length);
        var (allocated, consistent) = MeasureOverwrites(engine, length);
        var record = MemoryStore.OwnedRecords.Read(engine, "key"u8, 0);
        _ = await Assert.That(allocated).IsEqualTo(0L);
        _ = await Assert.That(consistent).IsTrue();
        _ = await Assert.That(record.AsSpan()[0]).IsEqualTo(byte.CreateChecked(64));
        _ = await Assert.That(record.AsSpan()[^1]).IsEqualTo(byte.CreateChecked(64));
    }

    /// <summary>Alternating reads and writes reuse both buffers until a snapshot escapes.</summary>
    [Test]
    public async Task BufferedReadKeepsPrivateRecord()
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var engine = storage.BackingStore!;
        var buffer = new ReadBuffer();
        var value = new byte[4096];
        engine.Set("key"u8, value);
        _ = MemoryStore.OwnedRecords.Read(engine, "key"u8, 0, destination: buffer);
        var start = GC.GetAllocatedBytesForCurrentThread();
        var consistent = true;
        for (byte i = 1; i <= 64; i++)
        {
            value[^1] = i;
            engine.Set("key"u8, value);
            var copy = MemoryStore.OwnedRecords.Read(engine, "key"u8, 0, destination: buffer);
            if (!copy.AsSpan().SequenceEqual(value))
                consistent = false;
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - start;
        var snapshot = MemoryStore.OwnedRecords.Read(engine, "key"u8, 0, destination: buffer);
        var owned = MemoryStore.OwnedRecords.Read(engine, "key"u8, 0);
        engine.Set("key"u8, "short"u8);
        var shorter = MemoryStore.OwnedRecords.Read(engine, "key"u8, 0, destination: buffer);
        _ = await Assert.That(consistent).IsTrue();
        _ = await Assert.That(allocated).IsEqualTo(0L);
        _ = await Assert.That(shorter.AsSpan().SequenceEqual("short"u8)).IsTrue();
        _ = await Assert.That(ReferenceEquals(snapshot.Array, owned.Array)).IsTrue();
        _ = await Assert.That(snapshot.AsSpan().SequenceEqual(value)).IsTrue();
    }

    /// <summary>Readers keep complete binary snapshots while writers replace the same key.</summary>
    /// <param name="withTtl">Whether to keep a deadline on the key.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BinaryReadSurvivesConcurrentWrites(bool withTtl, CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: storage);
        var key = new SlotKey("versions", "concurrent");
        DateTime? deadline = withTtl ? DateTime.UtcNow.AddMinutes(5) : null;
        var first = new byte[4096];
        var second = new byte[4096];
        Array.Fill<byte>(first, 1);
        Array.Fill<byte>(second, 2);
        var one = new SlotEntry<SlotValue>(SlotValue.FromBinary(first), 1, deadline);
        var two = new SlotEntry<SlotValue>(SlotValue.FromBinary(second), 2, deadline);
        cache.Set(key, one, cancellationToken);
        var held = cache.GetValue(key, cancellationToken).Value.Memory;
        using var barrier = new Barrier(2);
        var writer = Task.Factory.StartNew(
            () =>
            {
                barrier.SignalAndWait(cancellationToken);
                for (var i = 0; i < 2000; i++)
                    cache.Set(key, (i & 1) == 0 ? one : two, cancellationToken);
            },
            cancellationToken,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
        barrier.SignalAndWait(cancellationToken);
        var consistent = true;
        var owner = cache;
        var lookup = new SlotUtf8Key(Encoding.UTF8.GetBytes(key.Key), 0) { Destination = new ReadBuffer() };
        for (var i = 0; i < 1000; i++)
        {
            var copied = owner.GetValueUtf8(key.Namespace, in lookup, cancellationToken);
            consistent &= copied.Found && (copied.Value.Memory.Span.SequenceEqual(first) || copied.Value.Memory.Span.SequenceEqual(second));

            var entry = cache.GetEntry(key, cancellationToken);
            if (entry == null || entry.ExpiresUtc != deadline || !entry.Value.Memory.Span.SequenceEqual(entry.Version == 1 ? first : second))
                consistent = false;
        }

        await writer;
        _ = await Assert.That(consistent).IsTrue();
        _ = await Assert.That(held.Span.SequenceEqual(first)).IsTrue();
        var last = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(last?.Version).IsEqualTo(2L);
        _ = await Assert.That(last!.Value.Memory.Span.SequenceEqual(second)).IsTrue();
    }

    /// <summary>An existing empty record is distinguishable from a missing key.</summary>
    [Test]
    public async Task RecordDistinguishesEmptyFromMissing()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "records"), 64, 128L << 20, 1);
            store.Set("key"u8, []);
            var empty = MemoryStore.OwnedRecords.Read(store, "key"u8, 0);
            _ = await Assert.That(empty.Array).IsNotNull();
            _ = await Assert.That(empty.Count).IsEqualTo(0);
            _ = await Assert.That(MemoryStore.OwnedRecords.Read(store, "missing"u8, 0).Array).IsNull();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Equal tags still require the full key, and the published record observes its own deadline.</summary>
    [Test]
    public async Task PublishedReadChecksFullKeyAndExpiry()
    {
        var (original, other, expired, live, replacement) = ReadAcrossExpiry();
        _ = await Assert.That(original.AsSpan().SequenceEqual("first"u8)).IsTrue();
        _ = await Assert.That(other.AsSpan().SequenceEqual("second"u8)).IsTrue();
        _ = await Assert.That(expired.Array).IsNull();
        _ = await Assert.That(live.AsSpan().SequenceEqual("second"u8)).IsTrue();
        _ = await Assert.That(replacement.AsSpan().SequenceEqual("new"u8)).IsTrue();
    }

    /// <summary>Reads a prefix of an inline or external cold value without allocating the value.</summary>
    /// <param name="length">Size of the stored value.</param>
    [Test]
    [Arguments(32)]
    [Arguments(131072)]
    public async Task ColdPrefixDoesNotAllocateValue(int length)
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "records");
            var bytes = new byte[length];
            "record-header"u8.CopyTo(bytes);
            using (var initial = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 1))
            {
                initial.Set("key"u8, bytes);
                _ = initial.CreateRecoveryPoint();
            }

            using var engine = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            var prefix = new byte["record-header"u8.Length];
            _ = await Assert.That(MemoryStore.OwnedRecords.TryReadPrefix(engine, "key"u8, prefix)).IsTrue();
            var before = GC.GetAllocatedBytesForCurrentThread();
            var found = MemoryStore.OwnedRecords.TryReadPrefix(engine, "key"u8, prefix);
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            _ = await Assert.That(found).IsTrue();
            _ = await Assert.That(prefix.AsSpan().SequenceEqual("record-header"u8)).IsTrue();
            _ = await Assert.That(allocated).IsEqualTo(0L);
            _ = await Assert.That(MemoryStore.OwnedRecords.TryReadPrefix(engine, "missing"u8, prefix)).IsFalse();
            _ = await Assert.That(MemoryStore.OwnedRecords.TryReadPrefix(engine, "key"u8, new byte[length + 1])).IsFalse();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A header lookup includes resident slots displaced from the home bucket.</summary>
    [Test]
    public async Task PrefixFindsOverflowResident()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "records"), 64, 128L << 20, 2);
            var backingBefore = store.BackingBytes;
            var (count, found, matches) = ReadOverflowPrefix(store);
            _ = await Assert.That(count).IsEqualTo(33);
            _ = await Assert.That(store.BackingBytes).IsEqualTo(backingBefore);
            _ = await Assert.That(found).IsTrue();
            _ = await Assert.That(matches).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A resident header probe reads the newly published bytes after a replacement.</summary>
    [Test]
    public async Task ResidentPrefixFollowsChanges()
    {
        var (first, second, oversized, removed) = ReadResidentPrefixes();
        _ = await Assert.That(first).IsTrue();
        _ = await Assert.That(second).IsTrue();
        _ = await Assert.That(oversized).IsFalse();
        _ = await Assert.That(removed).IsFalse();
    }

    /// <summary>Writes a separate header and value, then checks both tiers return the same complete records.</summary>
    [Test]
    public async Task SegmentedWriteSurvivesSpill()
    {
        var (spilled, verified) = WriteSegmentedRecords();
        _ = await Assert.That(spilled).IsTrue();
        _ = await Assert.That(verified).IsEqualTo(48);
    }

    private static (long Allocated, bool Consistent) MeasureOverwrites(MemoryStore engine, int length)
    {
        var bytes = new byte[length];
        Span<byte> prefix = stackalloc byte[28];
        prefix.Clear();
        MemoryStore.OwnedRecords.Set(engine, "key"u8, prefix, bytes);
        _ = MemoryStore.OwnedRecords.TryReadPrefix(engine, "key"u8, prefix);
        MemoryStore.OwnedRecords.Set(engine, "key"u8, prefix, bytes);
        var before = GC.GetAllocatedBytesForCurrentThread();
        var consistent = true;
        for (byte i = 1; i <= 64; i++)
        {
            if (!MemoryStore.OwnedRecords.TryReadPrefix(engine, "key"u8, prefix) || prefix[0] != i - 1)
                consistent = false;

            prefix[0] = i;
            bytes[^1] = i;
            MemoryStore.OwnedRecords.Set(engine, "key"u8, prefix, bytes);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        return (allocated, consistent);
    }

    private static (bool Spilled, int Verified) WriteSegmentedRecords()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            const int count = 48;
            var payload = new byte[4096];
            payload.AsSpan().Fill(91);
            Span<byte> key = stackalloc byte[sizeof(int)];
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "records"), 64, 128L << 20, 1);
            var initialBytes = store.BackingBytes;
            for (var value = 0; value < count; value++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(key, value);
                MemoryStore.OwnedRecords.Set(store, key, key, payload);
            }

            var spilled = store.BackingBytes > initialBytes;
            var verified = 0;
            for (var value = 0; value < count; value++)
            {
                BinaryPrimitives.WriteInt32LittleEndian(key, value);
                var read = MemoryStore.OwnedRecords.Read(store, key, 0).AsSpan();
                if (read.Length == payload.Length + key.Length && read[..key.Length].SequenceEqual(key) && read[key.Length..].SequenceEqual(payload))
                    verified++;
            }

            return (spilled, verified);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    private static (bool First, bool Second, bool Oversized, bool Removed) ReadResidentPrefixes()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "records"), 64, 128L << 20, 16);
            Span<byte> prefix = stackalloc byte[3];
            store.Set("key"u8, "first"u8);
            var first = MemoryStore.OwnedRecords.TryReadPrefix(store, "key"u8, prefix) && prefix.SequenceEqual("fir"u8);
            store.Set("key"u8, "second"u8);
            var second = MemoryStore.OwnedRecords.TryReadPrefix(store, "key"u8, prefix) && prefix.SequenceEqual("sec"u8);
            Span<byte> partial = stackalloc byte[7];
            var oversized = MemoryStore.OwnedRecords.TryReadPrefix(store, "key"u8, partial);
            store.Remove("key"u8);
            var removed = MemoryStore.OwnedRecords.TryReadPrefix(store, "key"u8, prefix);
            return (first, second, oversized, removed);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    private static (int Count, bool Found, bool Matches) ReadOverflowPrefix(MemoryStore store)
    {
        Span<byte> key = stackalloc byte[sizeof(int)];
        var count = 0;
        for (var candidate = 0; candidate < 128 && count < 33; candidate++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(key, candidate);

            // With two homes, the high bit of the low hash word selects the home.
            if ((KeyHasher.Compute(key, 317) & 0x80000000) != 0)
                continue;
            store.Set(key, "payload"u8);
            count++;
        }

        Span<byte> prefix = stackalloc byte[3];
        var found = MemoryStore.OwnedRecords.TryReadPrefix(store, key, prefix);
        var matches = prefix.SequenceEqual("pay"u8);
        return (count, found, matches);
    }

    private static (ArraySegment<byte> Original, ArraySegment<byte> Other, ArraySegment<byte> Expired, ArraySegment<byte> Live, ArraySegment<byte> Replacement) ReadAcrossExpiry()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "records"), 64, 128L << 20, 1);
            Span<byte> first = stackalloc byte[sizeof(int)];
            Span<byte> second = stackalloc byte[sizeof(int)];
            FindTagCollision(first, second);
            store.Set(first, "first"u8, 10);
            store.Set(second, "second"u8);

            var original = MemoryStore.OwnedRecords.Read(store, first, 9);
            var other = MemoryStore.OwnedRecords.Read(store, second, 9);
            var expired = MemoryStore.OwnedRecords.Read(store, first, 10);
            var live = MemoryStore.OwnedRecords.Read(store, second, 10);
            store.Set(first, "new"u8);
            var replacement = MemoryStore.OwnedRecords.Read(store, first, 10);
            return (original, other, expired, live, replacement);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    private static void FindTagCollision(Span<byte> firstKey, Span<byte> secondKey)
    {
        Span<int> seen = stackalloc int[256];
        seen.Fill(-1);
        for (var i = 0; i <= seen.Length; i++)
        {
            BinaryPrimitives.WriteInt32LittleEndian(secondKey, i);
            var hash = KeyHasher.Compute(secondKey, 317);
            var tag = int.CreateTruncating(1 + (((hash >> 56) * 255) >> 8));
            if (seen[tag] >= 0)
            {
                BinaryPrimitives.WriteInt32LittleEndian(firstKey, seen[tag]);
                return;
            }

            seen[tag] = i;
        }

        throw new InvalidOperationException("No tag collision found.");
    }
}
