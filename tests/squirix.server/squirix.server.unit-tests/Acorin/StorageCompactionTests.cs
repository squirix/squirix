using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Exceptions;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Verifies which files compaction owns and how it bounds backing storage.</summary>
public sealed class StorageCompactionTests
{
    /// <summary>A similarly named independent store survives another store's recovery sweep.</summary>
    [Test]
    public async Task RecoveryKeepsIndependentStore()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var primary = Path.Join(directory.FullName, "cache");
            var sibling = primary + ".compact-0123456789abcdef0123456789abcdef";
            SaveValue(primary);
            SaveValue(sibling);
            using (var recovered = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), primary, 64, 128L << 20, 1))
            {
                _ = recovered.Compact(0);
                _ = recovered.CreateRecoveryPoint();
            }

            using var other = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), sibling, 64, 128L << 20, 1);
            var value = new byte["data"u8.Length];
            _ = await Assert.That(other.Get("key"u8, value, 0, out _)).IsEqualTo(value.Length);
            _ = await Assert.That(value.AsSpan().SequenceEqual("data"u8)).IsTrue();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>A failed copy closes its candidate index and leaves the active generation readable.</summary>
    [Test]
    public async Task FailedCopyClosesCandidateIndex()
    {
        var directory = Directory.CreateTempSubdirectory();
        var candidates = new List<SafeFileHandle>(1);
        try
        {
            using var store = new DiskStore(
                new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance),
                Path.Join(directory.FullName, "cache"),
                new DiskStore.Options(64, 0, false, false, 0, 0, 317),
                null);
            store.Set(7, "key"u8, "value"u8, 0);
            Exception? copyError = null;
            try
            {
                _ = store.Compact(0, OpenReadOnly);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                copyError = ex;
            }

            _ = await Assert.That(copyError).IsNotNull();
            _ = await Assert.That(candidates.Count).IsEqualTo(1);
            _ = await Assert.That(candidates[0].IsClosed).IsTrue();
            _ = await Assert.That(store.GetUnderResidentStripe(7, "key"u8, [], 0, out _)).IsEqualTo(5);
        }
        finally
        {
            if (candidates.Count != 0)
                candidates[0].Dispose();
            directory.Delete(true);
        }

        return;

        SafeFileHandle OpenReadOnly(string path, FileOptions options)
        {
            File.WriteAllBytes(path, []);
            var candidate = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Delete, options);
            candidates.Add(candidate);
            return candidate;
        }
    }

    /// <summary>A tombstone does not reference the end of the external value file.</summary>
    [Test]
    public async Task TombstoneUsesZeroValueOffset()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(directory.FullName, "cache");
            using (var store = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), path, new DiskStore.Options(64, 0, false, false, 0, 0, 317), null))
            {
                store.Set(7, "external"u8, new byte[2048], 0);
                store.Remove(7, "external"u8);
            }

            const long offset = (64 * sizeof(long)) + 40 + 8 + 32;
            _ = await Assert.That(ReadOffset(path, offset)).IsEqualTo(0L);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Churning resident-only values leaves the on-disk directory unchanged.</summary>
    [Test]
    public async Task ResidentRemovalsLeaveNoTombstones()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "cache"), 64, 128L << 20, maxSets: 1);
            var size = store.BackingBytes;
            for (var i = 0; i < 128; i++)
            {
                store.Set("key"u8, "value"u8);
                store.Remove("key"u8);
            }

            _ = await Assert.That(store.BackingBytes).IsEqualTo(size);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>When the backing write budget is exhausted the write fails before publishing a value.</summary>
    [Test]
    public async Task BudgetRejectsWriteWithoutDiskSpace()
    {
        const int budget = (128 << 20) + (128 << 10);
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), budget);
        var original = store.Write(SlotValue.FromText("value"), default);
        _ = await Assert.That(original.IsReference).IsTrue();

        _ = NodeExceptionAssert.For<PressureException>().Throws(
            (store, original),
            static state =>
            {
                var oversized = SlotValue.FromBinary(GC.AllocateUninitializedArray<byte>(budget));
                _ = state.store.Write(oversized, state.original);
            });
        _ = await Assert.That(store.Read(original).Memory.Span.SequenceEqual("value"u8)).IsTrue();
    }

    /// <summary>A committed replacement stays readable when the backing quota is full.</summary>
    [Test]
    public async Task CommittedValueCanStayInRam()
    {
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), 128L << 20, true);
        var value = store.Write(SlotValue.FromText("committed"), default);
        _ = await Assert.That(value.IsReference).IsFalse();
        _ = await Assert.That(value.Memory.Span.SequenceEqual("committed"u8)).IsTrue();
    }

    /// <summary>An expired RAM-only value needs no tombstone or backing write.</summary>
    /// <exception cref="IOException">The test unexpectedly reaches backing publication.</exception>
    [Test]
    public async Task ResidentOnlyExpirySkipsBackingWrite()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "cache"), 64, 128L << 20, maxSets: 1);
            store.Set("key"u8, "value"u8, 5);
            store.BeforeHeadPublication = static () => throw new IOException("Unexpected tombstone.");
            var bytes = store.BackingBytes;
            _ = await Assert.That(store.Get("key"u8, [], 5, out var resident)).IsEqualTo(-1);
            _ = await Assert.That(resident).IsFalse();
            _ = await Assert.That(store.BackingBytes).IsEqualTo(bytes);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Scratch cleanup removes abandoned data and preserves another active instance.</summary>
    /// <exception cref="SkipTestException">Thrown when the platform does not enforce lease sharing.</exception>
    [Test]
    public async Task ReclaimKeepsOwnedScratchDirectory()
    {
        var root = Directory.CreateTempSubdirectory();
        try
        {
            using var active = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root.FullName);
            ScratchDirectoryTests.RequireExclusiveLease(active.Path + ".lease");
            var abandoned = Path.Join(root.FullName, "squirix-acorin-v2-" + Guid.NewGuid().ToString("N"));
            _ = Directory.CreateDirectory(abandoned);
            await File.WriteAllBytesAsync(abandoned + ".lease", [], CancellationToken.None);
            await File.WriteAllBytesAsync(Path.Join(abandoned, "payloads"), [], CancellationToken.None);
            await File.WriteAllBytesAsync(Path.Join(active.Path, "payloads"), [], CancellationToken.None);

            using var next = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root.FullName);
            _ = await Assert.That(Directory.Exists(abandoned)).IsFalse();
            _ = await Assert.That(File.Exists(abandoned + ".lease")).IsFalse();
            _ = await Assert.That(File.Exists(Path.Join(active.Path, "payloads"))).IsTrue();
        }
        finally
        {
            root.Delete(true);
        }
    }

    /// <summary>LFU can decline an insertion without attempting to write an oversized value.</summary>
    [Test]
    public async Task LfuRefusalSkipsPayloadWrite()
    {
        const int budget = (128 << 20) + (128 << 10);
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), budget);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lfu }, payloads: store);
        var first = SlotKey.Default("first");
        var second = SlotKey.Default("second");
        var third = SlotKey.Default("third");
        var token = CancellationToken.None;
        var value = new SlotEntry<SlotValue>(SlotValue.FromText("existing"));
        cache.Set(first, value, token);
        cache.Set(second, value, token);
        _ = await Assert.That(cache.GetValue(first, token).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(second, token).Found).IsTrue();

        var oversized = SlotValue.FromBinary(GC.AllocateUninitializedArray<byte>(budget));
        cache.Set(third, new SlotEntry<SlotValue>(oversized), token);
        _ = await Assert.That(cache.GetValue(third, token).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(first, token).Found).IsTrue();
        _ = await Assert.That(cache.GetValue(second, token).Found).IsTrue();
    }

    /// <summary>A committed RAM replacement retires the Acorin record previously owned by its slot.</summary>
    [Test]
    public async Task ReplacementRetiresAcorinRecord()
    {
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), (128L << 20) + (128 << 10), true);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: store);
        var key = SlotKey.Default("key");
        var token = CancellationToken.None;
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("before")), token);

        _ = await Assert.That(FindKeyRecord(store, key)).IsNotNull();
        _ = await Assert.That(cache.GetValue(key, token).Value.Memory.Span.SequenceEqual("before"u8)).IsTrue();
        var pressure = store.Write(SlotValue.FromBinary(new byte[16 << 20]), default);
        _ = await Assert.That(pressure.IsReference).IsTrue();

        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("after")), token);
        var result = cache.GetValue(key, token);
        _ = await Assert.That(result.Found).IsTrue();
        _ = await Assert.That(result.Value.Memory.Span.SequenceEqual("after"u8)).IsTrue();
        _ = await Assert.That(FindKeyRecord(store, key)).IsNull();
    }

    /// <summary>A full compaction candidate leaves live backing data readable and allows retry.</summary>
    /// <exception cref="IOException">The candidate factory simulates a full scratch volume.</exception>
    [Test]
    public async Task FullCompactionKeepsActiveGeneration()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "cache"), 64, 128L << 20, maxSets: 1);
            store.Set("key"u8, "backing"u8);
            store.Flush();
            _ = NodeExceptionAssert.For<ScratchCapacityException>().Throws(
                store,
                static candidate => _ = candidate.Compact(
                    0,
                    static (_, _) => throw new IOException(
                        "Scratch exhausted.",
                        OperatingSystem.IsWindows() ? ScratchCapacityException.WindowsDiskFull : ScratchCapacityException.UnixNoSpace)));
            _ = await Assert.That(ReadsExpectedBackingValue(store)).IsTrue();
            _ = store.Compact(0);
            _ = await Assert.That(store.Get("key"u8, [], 0, out _)).IsEqualTo(7);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Recovery can restore a value when ordinary writes would exceed the backing quota.</summary>
    [Test]
    public async Task RecoveryCanRestoreBeyondQuota()
    {
        using var store = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), 128L << 20);
        var physical = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: store);
        var key = SlotKey.Default("key");
        await physical.InsertRecoveryAsync(key, new SlotEntry<SlotValue>(SlotValue.FromText("restored")), CancellationToken.None);
        var restored = physical.GetValue(key, CancellationToken.None);
        _ = await Assert.That(restored.Found).IsTrue();
        _ = await Assert.That(restored.Value.Memory.Span.SequenceEqual("restored"u8)).IsTrue();
    }

    /// <summary>An expired dirty replacement masks its older backing value throughout scratch compaction.</summary>
    [Test]
    public async Task ExpiredReplacementMasksBackingValue()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(directory.FullName, "cache"), 64, 128L << 20, maxSets: 1);
            store.Set("key"u8, "old"u8);
            store.Flush();
            store.Set("key"u8, "new"u8, 5);
            _ = store.Compact(5, flushResidents: false);
            _ = await Assert.That(store.Get("key"u8, [], 4, out var fromRam)).IsEqualTo(3);
            _ = await Assert.That(fromRam).IsTrue();

            _ = await Assert.That(store.Get("key"u8, [], 5, out fromRam)).IsEqualTo(-1);
            _ = await Assert.That(fromRam).IsFalse();
            _ = await Assert.That(store.Get("key"u8, [], 5, out _)).IsEqualTo(-1);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>A locked obsolete checkpoint neither fails a new checkpoint nor prevents reopening.</summary>
    /// <exception cref="SkipTestException">Delete sharing is enforced only on Windows.</exception>
    [Test]
    public async Task LockedRetiredCheckpointIsDeferred()
    {
        if (!OperatingSystem.IsWindows())
            throw new SkipTestException("The test requires Windows delete sharing.");

        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(directory.FullName, "cache");
            SaveValue(path);
            var oldCheckpoint = path + ".commit";
            using (File.OpenHandle(oldCheckpoint))
            {
                using (var store = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1))
                {
                    _ = store.Compact(0);
                    _ = store.CreateRecoveryPoint();
                }

                _ = await Assert.That(File.Exists(oldCheckpoint)).IsTrue();
                using var restored = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
                _ = await Assert.That(restored.Get("key"u8, [], 0, out _)).IsEqualTo(4);
            }

            using var reopened = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            _ = await Assert.That(File.Exists(oldCheckpoint)).IsFalse();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>A store rejects an unsupported ancestor link before creating its backing files.</summary>
    /// <exception cref="SkipTestException">Creating symlinks requires privileges on some Windows hosts.</exception>
    [Test]
    public async Task RejectsSymlinkBeforeOpeningStore()
    {
        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var real = Directory.CreateDirectory(Path.Join(directory.FullName, "real")).FullName;
            var alias = Path.Join(directory.FullName, "alias");
            try
            {
                _ = Directory.CreateSymbolicLink(alias, real);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                throw new SkipTestException("The environment cannot create directory symlinks.");
            }

            _ = NodeExceptionAssert.For<IOException>().Throws(
                Path.Join(alias, "cache"),
                static path =>
                {
                    using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 1);
                });
            _ = await Assert.That(File.Exists(Path.Join(real, "cache"))).IsFalse();
        }
        finally
        {
            directory.Delete(true);
        }
    }

    /// <summary>Checkpoint publication accepts Windows paths beyond the legacy Win32 limit.</summary>
    /// <exception cref="SkipTestException">This scenario applies only to Windows.</exception>
    [Test]
    public async Task PublishesWindowsLongPath()
    {
        if (!OperatingSystem.IsWindows())
            throw new SkipTestException("The legacy path limit applies only to Windows.");

        var directory = Directory.CreateTempSubdirectory();
        try
        {
            var nested = Directory.CreateDirectory(Path.Join(directory.FullName, new string('a', 130), new string('b', 130)));
            var path = Path.Join(nested.FullName, "cache");
            SaveValue(path);
            using var restored = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            _ = await Assert.That(restored.Get("key"u8, [], 0, out _)).IsEqualTo(4);
        }
        finally
        {
            directory.Delete(true);
        }
    }

    private static byte[]? FindKeyRecord(PayloadStore store, SlotKey key)
    {
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        using var encoded = new KeyedSlotIndex<SlotValue>.EncodedKey(in lookup, stackalloc byte[256]);
        return store.ReadKeyed(encoded.Bytes).Array;
    }

    private static bool ReadsExpectedBackingValue(MemoryStore store)
    {
        Span<byte> bytes = stackalloc byte[7];
        return store.Get("key"u8, bytes, 0, out _) == bytes.Length && bytes.SequenceEqual("backing"u8);
    }

    private static long ReadOffset(string path, long offset)
    {
        using var handle = File.OpenHandle(path);
        Span<byte> bytes = stackalloc byte[sizeof(long)];
        for (var read = 0; read < bytes.Length;)
        {
            var count = RandomAccess.Read(handle, bytes[read..], offset + read);
            if (count == 0)
                throw new EndOfStreamException();
            read += count;
        }

        return BinaryPrimitives.ReadInt64LittleEndian(bytes);
    }

    private static void SaveValue(string path)
    {
        using var store = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 1);
        store.Set("key"u8, "data"u8);
        _ = store.CreateRecoveryPoint();
    }
}
