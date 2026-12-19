using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises scratch compaction and resident fallback at startup.</summary>
public sealed class ScratchCompactionTests
{
    /// <summary>Background reclamation includes appends and tombstones made after capture.</summary>
    [Test]
    public async Task BackgroundReclamationKeepsChangedBuckets()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "cache"), 64, 128L << 20, 1);
            var value = new byte[64 << 10];
            value[0] = 42;
            store.Set("changed"u8, "old"u8);
            store.Set("removed"u8, "old"u8);
            store.Flush();
            var result = store.Compact(
                0,
                (path, options) =>
                {
                    store.Remove("removed"u8);
                    store.Set("changed"u8, value, 10);
                    store.Set("added"u8, "fresh"u8);
                    Span<byte> key = stackalloc byte[1];
                    for (byte id = 1; id <= 64; id++)
                    {
                        key[0] = id;
                        value[^1] = id;
                        store.Set(key, value);
                    }

                    store.Flush();
                    return File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
                },
                false,
                true);

            _ = await Assert.That(result.Published).IsTrue();
            _ = await Assert.That(result.BytesAfter).IsEqualTo(store.BackingBytes);
            var buffer = new byte[value.Length];
            for (byte id = 1; id <= 64; id++)
            {
                value[^1] = id;
                _ = await Assert.That(store.Get([id], buffer, 1, out _)).IsEqualTo(value.Length);
                _ = await Assert.That(buffer.AsSpan().SequenceEqual(value)).IsTrue();
            }

            value[^1] = 0;
            _ = await Assert.That(store.Get("removed"u8, buffer, 1, out _)).IsEqualTo(-1);
            _ = await Assert.That(store.Get("changed"u8, buffer, 9, out _)).IsEqualTo(value.Length);
            _ = await Assert.That(buffer.AsSpan().SequenceEqual(value)).IsTrue();
            _ = await Assert.That(store.Get("changed"u8, buffer, 10, out _)).IsEqualTo(-1);
            _ = await Assert.That(store.Get("added"u8, buffer, 10, out _)).IsEqualTo(5);
            _ = await Assert.That(buffer.AsSpan(0, 5).SequenceEqual("fresh"u8)).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A shared group can retire a cache record during compaction without publishing stale disk data.</summary>
    [Test]
    public async Task CacheMutationInvalidatesScratchCopy()
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: payloads);
        var key = SlotKey.Default("retired");
        var retained = SlotKey.Default("retained");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromInteger(1)), CancellationToken.None);
        cache.Set(retained, new SlotEntry<SlotValue>(SlotValue.FromInteger(2)), CancellationToken.None);
        store.Flush();
        var removed = false;

        var stale = store.Compact(
            0,
            (candidate, options) =>
            {
                removed = cache.Remove(key, CancellationToken.None);
                return File.OpenHandle(candidate, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
            },
            false);
        _ = await Assert.That(removed).IsTrue();
        _ = await Assert.That(stale.Published).IsFalse();
        _ = await Assert.That(store.Compact(0, flushResidents: false).Published).IsTrue();
        _ = await Assert.That(cache.GetValue(key, CancellationToken.None).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(retained, CancellationToken.None).Value.Integer).IsEqualTo(2L);
    }

    /// <summary>A denied candidate can be retried while the existing generation remains available.</summary>
    [Test]
    public async Task CandidatePermissionFailureIsRetryable()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "cache"), 64, 128L << 20, 1);
            store.Set("key"u8, "backing"u8);
            store.Flush();
            var failure = NodeExceptionAssert.For<IOException>().Throws(
                store,
                static disk => _ = disk.Compact(0, static (_, _) => throw new UnauthorizedAccessException("Injected candidate creation failure."), false));

            _ = await Assert.That(failure.InnerException is UnauthorizedAccessException).IsTrue();
            _ = await Assert.That(ReadsExpectedBackingValue(store)).IsTrue();
            _ = await Assert.That(store.Compact(0, flushResidents: false).Published).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A second scratch compaction waits for a later retry and leaves the active copy intact.</summary>
    [Test]
    public async Task ConcurrentScratchCopyIsSkipped()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.FullName, "cache"), 64, 128L << 20, 1);
            store.Set("key"u8, "backing"u8);
            store.Flush();
            using var release = new ManualResetEventSlim();
            var copying = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var timeout = TimeSpan.FromSeconds(10);
            var first = Task.Factory.StartNew(
                () => store.Compact(
                    0,
                    (path, options) =>
                    {
                        copying.SetResult();
                        return release.Wait(timeout, CancellationToken.None)
                            ? File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options)
                            : throw new TimeoutException("Timed out waiting to finish the scratch copy.");
                    },
                    false),
                CancellationToken.None,
                TaskCreationOptions.None,
                TaskScheduler.Default);

            try
            {
                await copying.Task.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
                var second = store.Compact(0, flushResidents: false);
                _ = await Assert.That(second.Published).IsFalse();
            }
            finally
            {
                release.Set();
                var completed = await first;
                _ = await Assert.That(completed.Published).IsTrue();
            }

            _ = await Assert.That(ReadsExpectedBackingValue(store)).IsTrue();
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Scratch compaction releases the initial index and values after a successful switch.</summary>
    [Test]
    public async Task ScratchCompactionRetiresOriginalFiles()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(directory.FullName, "cache");
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            store.Set("key"u8, "backing"u8);
            const int offloadedLength = 64 << 20;
            store.Set("offloaded"u8, new byte[offloadedLength]);
            store.Flush();
            var result = store.Compact(0, flushResidents: false);
            _ = await Assert.That(result.Published).IsTrue();
            _ = await Assert.That(File.Exists(path)).IsFalse();
            _ = await Assert.That(File.Exists(path + ".values")).IsFalse();
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(store, static scratch => _ = scratch.CreateRecoveryPoint());
            _ = await Assert.That(ReadsExpectedBackingValue(store)).IsTrue();
            var length = store.Get("offloaded"u8, [], 0, out var resident);
            _ = await Assert.That(length).IsEqualTo(offloadedLength);
            _ = await Assert.That(resident).IsFalse();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Reads and tombstones can proceed during the copy and a stale candidate cannot resurrect a key.</summary>
    /// <exception cref="InvalidOperationException">The unaffected value became unavailable during the copy.</exception>
    [Test]
    public async Task ScratchCopyRejectsStaleHeads()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(directory.FullName, "cache");
            using var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            store.Set("key"u8, "backing"u8);
            store.Set("removed"u8, "old"u8);
            store.Flush();
            var stale = store.Compact(
                0,
                (candidate, options) =>
                {
                    if (!ReadsExpectedBackingValue(store))
                        throw new InvalidOperationException("The hot value is unavailable while the scratch copy is running.");
                    store.Remove("removed"u8);
                    return File.OpenHandle(candidate, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
                },
                false);
            _ = await Assert.That(stale.Published).IsFalse();
            _ = await Assert.That(File.Exists(path)).IsTrue();
            _ = await Assert.That(store.Get("removed"u8, [], 0, out _)).IsEqualTo(-1);

            var fresh = store.Compact(0, flushResidents: false);
            _ = await Assert.That(fresh.Published).IsTrue();
            _ = await Assert.That(store.Get("removed"u8, [], 0, out _)).IsEqualTo(-1);
            _ = await Assert.That(ReadsExpectedBackingValue(store)).IsTrue();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>A committed cache can write values when its scratch directory cannot be opened.</summary>
    [Test]
    public async Task ScratchUnavailableAllowsCommittedWrites()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var missing = Path.Join(directory.FullName, "missing");
            using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), allowResidentFallback: true, scratchRoot: missing);
            var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: store);
            var key = SlotKey.Default("key");
            var value = new SlotEntry<SlotValue>(SlotValue.FromText("journaled"));
            await cache.InsertRecoveryAsync(key, value, CancellationToken.None);
            var read = cache.GetValue(key, CancellationToken.None);
            _ = await Assert.That(read.Found).IsTrue();
            _ = await Assert.That(read.Value.Memory.Span.SequenceEqual("journaled"u8)).IsTrue();
            _ = NodeExceptionAssert.For<DirectoryNotFoundException>().Throws(
                missing,
                static path =>
                {
                    using var unavailable = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), scratchRoot: path);
                });
        }
        finally
        {
            directory.Delete(true);
        }
    }

    private static bool ReadsExpectedBackingValue(MemoryStore store)
    {
        Span<byte> bytes = stackalloc byte[7];
        return store.Get("key"u8, bytes, 0, out _) == bytes.Length && bytes.SequenceEqual("backing"u8);
    }
}
