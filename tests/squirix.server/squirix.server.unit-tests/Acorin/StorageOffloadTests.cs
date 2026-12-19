using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks cold reads and compaction across the resident and backing stores.</summary>
public sealed class StorageOffloadTests
{
    /// <summary>A cold read leaves dirty resident entries alone even after repeated access.</summary>
    /// <param name="bufferSize">Destination capacity for the staged or direct read.</param>
    [Test]
    [Arguments(16)]
    [Arguments(65536)]
    public async Task ColdReadsDoNotSpillDirtyEntries(int bufferSize)
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using (var initial = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 1))
            {
                initial.Set("cold"u8, "value"u8);
                _ = initial.CreateRecoveryPoint();
            }

            using var store = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            FillResidentSet(store);

            var buffer = new byte[bufferSize];
            store.BeforeHeadPublication = static () => throw new IOException("Unexpected writeback from a read.");
            try
            {
                for (var i = 0; i < 2; i++)
                {
                    var size = store.Get("cold"u8, buffer, 0, out var fromRam);
                    _ = await Assert.That(size).IsEqualTo(5);
                    _ = await Assert.That(buffer.AsSpan(0, size).SequenceEqual("value"u8)).IsTrue();
                    _ = await Assert.That(fromRam).IsFalse();
                }
            }
            finally
            {
                store.BeforeHeadPublication = null;
            }

            for (var i = 0; i < 32; i++)
            {
                var size = store.Get([byte.CreateChecked(i)], buffer, 0, out var fromRam);
                _ = await Assert.That(size).IsEqualTo(5);
                _ = await Assert.That(buffer.AsSpan(0, size).SequenceEqual("dirty"u8)).IsTrue();
                _ = await Assert.That(fromRam).IsTrue();
            }
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>A staged cold read rechecks the resident value after a concurrent write.</summary>
    [Test]
    public async Task StagedReadRechecksConcurrentWrite()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            var path = Path.Join(folder.FullName, "cache");
            using (var initial = new MemoryStore(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, maxSets: 1))
            {
                initial.Set("key"u8, "before"u8);
                _ = initial.CreateRecoveryPoint();
            }

            using var store = MemoryStore.Reopen(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), path, 64, 128L << 20, 1);
            await CheckConcurrentWriteAsync(store);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    /// <summary>Compaction preserves distinct colliding keys and lets deletion and expiry shadow older values.</summary>
    [Test]
    public async Task CompactionKeepsDistinctCollisions()
    {
        var folder = Directory.CreateTempSubdirectory();
        try
        {
            const ulong hash = 5000;
            using var store = new DiskStore(new DiagnosticSinkAdapter(NullLogger<DiskStore>.Instance), Path.Join(folder.FullName, "cache"), new DiskStore.Options(8192, 0, false, false, 0, 0, 317), null);
            store.Set(7, "first"u8, "one"u8, 0);
            store.Set(hash, "blue"u8, "old"u8, 0);
            store.Set(hash, "cyan"u8, "two"u8, 0);
            store.Set(hash, "gone"u8, "old"u8, 0);
            store.Set(hash, "oldx"u8, "old"u8, 0);
            store.Set(hash, "blue"u8, "new"u8, 0);
            store.Set(hash, "oldx"u8, "exp"u8, 75);
            store.Remove(hash, "gone"u8);

            var result = store.Compact(100);
            _ = await Assert.That(result.Examined).IsEqualTo(8L);
            _ = await Assert.That(result.Kept).IsEqualTo(3L);
            var buffer = new byte["one"u8.Length];
            _ = await Assert.That(store.GetUnderResidentStripe(7, "first"u8, buffer, 100, out _)).IsEqualTo(3);
            _ = await Assert.That(buffer.AsSpan().SequenceEqual("one"u8)).IsTrue();
            _ = await Assert.That(store.GetUnderResidentStripe(hash, "blue"u8, buffer, 100, out _)).IsEqualTo(3);
            _ = await Assert.That(buffer.AsSpan().SequenceEqual("new"u8)).IsTrue();
            _ = await Assert.That(store.GetUnderResidentStripe(hash, "cyan"u8, buffer, 100, out _)).IsEqualTo(3);
            _ = await Assert.That(buffer.AsSpan().SequenceEqual("two"u8)).IsTrue();
            _ = await Assert.That(store.GetUnderResidentStripe(hash, "gone"u8, buffer, 100, out _)).IsEqualTo(-1);
            _ = await Assert.That(store.GetUnderResidentStripe(hash, "oldx"u8, buffer, 100, out _)).IsEqualTo(-1);
        }
        finally
        {
            folder.Delete(true);
        }
    }

    private static void FillResidentSet(MemoryStore store)
    {
        for (var i = 0; i < 32; i++)
            store.Set([byte.CreateChecked(i)], "dirty"u8);
    }

    private static async Task CheckConcurrentWriteAsync(MemoryStore store)
    {
        using var release = new ManualResetEventSlim();
        var captured = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(10);
        var buffer = new byte["before"u8.Length];
        store.ColdReadCompleted = () =>
        {
            captured.SetResult();
            if (!release.Wait(timeout, CancellationToken.None))
                throw new TimeoutException("Timed out waiting for the concurrent write.");
        };
        var read = Task.Factory.StartNew(
            () =>
            {
                var length = store.Get("key"u8, buffer, 0, out var fromRam);
                return (length, fromRam);
            },
            CancellationToken.None,
            TaskCreationOptions.None,
            TaskScheduler.Default);
        (int Length, bool FromRam) result;
        try
        {
            await captured.Task.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
            store.Set("key"u8, "after"u8);
        }
        finally
        {
            release.Set();
            store.ColdReadCompleted = null;
            result = await read;
        }

        _ = await Assert.That(result.Length).IsEqualTo(5);
        _ = await Assert.That(result.FromRam).IsTrue();
        _ = await Assert.That(buffer.AsSpan(0, result.Length).SequenceEqual("after"u8)).IsTrue();
    }
}
