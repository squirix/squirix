using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks reopening a compacted physical store with an external value.</summary>
public sealed class StorageRecoveryTests
{
    /// <summary>Reads the exact external payload before its deadline after reopening the compacted generation.</summary>
    [Test]
    public async Task ReopenPreservesPayloadAndExpiry()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(directory.FullName, "cache");
            var payload = new byte[8193];
            for (var i = 0; i < payload.Length; i++)
                payload[i] = byte.CreateTruncating((i * 37) + (i / 251));
            using (var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 16))
            {
                store.Set("removed"u8, "old"u8);
                store.Set("key"u8, payload, 200);
                store.Remove("removed"u8);
                _ = store.Compact(100);
                _ = store.CreateRecoveryPoint();
            }

            using var recovered = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 16);
            var buffer = new byte[payload.Length];
            var length = recovered.Get("key"u8, buffer, 199, out var fromRam);
            _ = await Assert.That(length).IsEqualTo(payload.Length);
            _ = await Assert.That(fromRam).IsFalse();
            _ = await Assert.That(buffer.AsSpan().SequenceEqual(payload)).IsTrue();
            _ = await Assert.That(recovered.Get("key"u8, buffer, 200, out _)).IsEqualTo(-1);
            _ = await Assert.That(recovered.Get("removed"u8, buffer, 100, out _)).IsEqualTo(-1);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Reports that a store has no recovery point even after a clean close.</summary>
    [Test]
    public async Task ReopenRequiresPublishedRecoveryPoint()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using (var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 16))
                store.Set("key"u8, "value"u8);

            var failure = NodeExceptionAssert.For<InvalidDataException>().Throws(
                path,
                static path =>
                {
                    using var reopened = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 16);
                });
            _ = await Assert.That(failure.Message.Contains("No recovery point was published", StringComparison.Ordinal)).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Recovers the published directory and value even after a later clean flush.</summary>
    [Test]
    public async Task ReopenRestoresLastPublishedValue()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using (var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 16))
            {
                store.Set("key"u8, "committed"u8);
                _ = store.CreateRecoveryPoint();
                store.Set("key"u8, "uncommitted"u8);
            }

            using var reopened = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 16);
            var value = new byte["committed"u8.Length];
            _ = await Assert.That(reopened.Get("key"u8, value, 0, out _)).IsEqualTo(value.Length);
            _ = await Assert.That(value.AsSpan().SequenceEqual("committed"u8)).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Failed writeback still closes the store and releases its ownership file.</summary>
    [Test]
    public void FailedDisposeClosesMemoryStore()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 16);
            store.Set("key"u8, "value"u8);
            store.BeforeHeadPublication = FailHeadPublication;
            _ = NodeExceptionAssert.For<IOException>().Throws(store, static store => store.Dispose());
            _ = NodeExceptionAssert.For<ObjectDisposedException>().Throws(store, static store => store.Set("key"u8, "next"u8));
            using var ownership = File.OpenHandle(path + ".lock", FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A failed synchronous append leaves other keys readable and can be retried.</summary>
    [Test]
    public async Task FailedAppendLeavesOtherKeysReadable()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            var options = new DiskStore.Options(64, 0, false, false, 0, 0, 317);
            using var store = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), path, in options, null);
            var keptHash = KeyHasher.Compute("kept"u8, 317);
            store.Set(keptHash, "kept"u8, "value"u8, 0);
            store.BeforeHeadPublication = FailHeadPublication;
            var failure = NodeExceptionAssert.For<IOException>().Throws(store, static store => store.Set(KeyHasher.Compute("key"u8, 317), "key"u8, new byte[65536], 0));
            _ = await Assert.That(failure.Message).IsEqualTo("Injected head publication failure.");
            var output = new byte["value"u8.Length];
            _ = await Assert.That(store.GetUnderResidentStripe(keptHash, "kept"u8, output, 0, out _)).IsEqualTo(output.Length);
            _ = await Assert.That(output.AsSpan().SequenceEqual("value"u8)).IsTrue();

            var hash = KeyHasher.Compute("key"u8, 317);
            _ = await Assert.That(store.GetUnderResidentStripe(hash, "key"u8, [], 0, out _)).IsEqualTo(-1);
            store.BeforeHeadPublication = null;
            var large = new byte[65536];
            store.Set(hash, "key"u8, large, 0);
            _ = await Assert.That(store.GetUnderResidentStripe(hash, "key"u8, [], 0, out _)).IsEqualTo(large.Length);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>The cache reserves enough space to store a full uncompressed page.</summary>
    [Test]
    public async Task RejectsRecordCacheSmallerThanOneImage()
    {
        const int imageBytes = 4096 + (4096 / 32);
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(
            imageBytes - 1,
            static bytes =>
            {
                using var cache = new RecordCache(bytes);
            });
        using var valid = new RecordCache(imageBytes);
        _ = await Assert.That(valid.Stats.Capacity).IsEqualTo(imageBytes);
    }

    /// <summary>A disk directory consumes the writeback budget after falling back from resident heads.</summary>
    [Test]
    public async Task DiskDirectoryConsumesWriteWindowBudget()
    {
        var window = new WriteWindow(16384, 0);
        var first = window.BeginWrite(4096, static () => { });
        window.EndWrite(first);
        window.UseDiskDirectory(4096);
        var second = window.BeginWrite(1, static () => { });
        window.EndWrite(second);
        _ = await Assert.That(window.Waits).IsEqualTo(1L);
    }

    /// <summary>Concurrent overwrites publish each resident value as a whole.</summary>
    /// <exception cref="InvalidOperationException">An overwrite was not published as a complete value.</exception>
    [Test]
    public void ConcurrentReadersObserveCompleteValues()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "cache"), 64, 128L << 20, maxSets: 16);
            store.Set("shared"u8, new byte[65536]);
            _ = Parallel.For(0, 6, worker => OverwriteOrReadValue(store, worker));
            var result = new byte[65536];
            if (store.Get("shared"u8, result, 0, out _) != result.Length || result[0] is not (1 or 3 or 5) || result.AsSpan().ContainsAnyExcept(result[0]))
                throw new InvalidOperationException("No complete overwrite became visible.");
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A persisted chain with a nondecreasing link reports damaged data.</summary>
    [Test]
    public async Task RejectsInvalidBackingChainLink()
    {
        const int buckets = 64;
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using (var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, buckets, 128L << 20, maxSets: 16))
            {
                store.Set("key"u8, "value"u8);
                _ = store.CreateRecoveryPoint();
            }

            const int firstRecord = buckets * sizeof(long);
            WriteSelfLink(path, firstRecord);

            using var reopened = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, buckets, 128L << 20, 16);
            var error = NodeExceptionAssert.For<InvalidDataException>().Throws(reopened, static store => _ = store.Get("key"u8, [], 0, out _));
            _ = await Assert.That(error.Message).IsEqualTo("Invalid link in cold-store chain");
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Failed creation removes the new index and preserves the existing values file.</summary>
    [Test]
    public async Task FailedCreationCanBeRetried()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            var values = path + ".values";
            await File.WriteAllBytesAsync(values, [42], CancellationToken.None);
            _ = NodeExceptionAssert.For<IOException>().Throws(
                path,
                static path =>
                {
                    using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 16);
                });
            _ = await Assert.That(File.Exists(path)).IsFalse();
            var saved = await File.ReadAllBytesAsync(values, CancellationToken.None);
            _ = await Assert.That(saved.AsSpan().SequenceEqual("*"u8)).IsTrue();
            File.Delete(values);
            using var retry = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 16);
            _ = await Assert.That(File.Exists(path)).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Sealed pages round-trip with the managed codec when native compression is disabled.</summary>
    [Test]
    public async Task ManagedCodecRestoresSealedPage()
    {
        using var cache = new RecordCache(1 << 20, false);
        _ = await Assert.That(RoundTripsSealedPage(cache)).IsTrue();
        _ = await Assert.That(cache.Stats.Images).IsEqualTo(1L);
        _ = await Assert.That(cache.Stats.Compressed).IsLessThan(cache.Stats.Physical);
    }

    private static void WriteSelfLink(string path, long position)
    {
        using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Write);
        Span<byte> link = stackalloc byte[sizeof(long)];
        BinaryPrimitives.WriteInt64LittleEndian(link, position);
        RandomAccess.Write(handle, link, position);
    }

    private static bool RoundTripsSealedPage(RecordCache cache)
    {
        Span<byte> record = stackalloc byte[72];
        record.Clear();
        BinaryPrimitives.WriteInt32LittleEndian(record[28..], 32);
        record[40..].Fill(17);
        cache.Add(0, record);
        cache.Add(16 * 4096, record);

        Span<byte> restored = stackalloc byte[72];
        return cache.Read(0, restored) == restored.Length && restored.SequenceEqual(record);
    }

    private static void OverwriteOrReadValue(MemoryStore store, int worker)
    {
        var bytes = new byte[65536];
        if ((worker & 1) == 0)
        {
            Array.Fill(bytes, byte.CreateChecked(worker + 1));
            for (var i = 0; i < 32; i++)
                store.Set("shared"u8, bytes);
            return;
        }

        for (var i = 0; i < 32; i++)
        {
            if (store.Get("shared"u8, bytes, 0, out _) != bytes.Length || bytes[0] is not (0 or 1 or 3 or 5) || bytes.AsSpan().ContainsAnyExcept(bytes[0]))
                throw new InvalidOperationException("The reader observed an incomplete value.");
        }
    }

    private static void FailHeadPublication() => throw new IOException("Injected head publication failure.");
}
