using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises generation publication and cleanup in the segmented scratch engine.</summary>
public sealed class ScratchGenerationTests
{
    private const int ExtentBytes = 4 << 20;
    private static readonly byte[] Key = [0x6b, 0x65, 0x79];
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    /// <summary>A failed candidate write leaves the original generation and releases its reserved bytes.</summary>
    [Test]
    public async Task FailedCandidateWriteReturnsQuota()
    {
        using var root = new TempDirectory("scratch-generation");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root);
        using var store = CreateStore(folder);
        var hash = MemoryStore.OwnedRecords.Hash(store, Key);
        var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
        store.Set(Key, CreateValue(5));
        var charged = store.AllocatedBackingBytes;
        var candidate = new Candidate();
        segment.BeforeScratchCandidateWrite = static () => throw new IOException("Injected candidate write failure.");
        var error = NodeExceptionAssert.For<IOException>().Throws((Store: store, Candidate: candidate), static state => _ = state.Store.Compact(0, state.Candidate.Open, false));
        segment.BeforeScratchCandidateWrite = null;

        _ = await Assert.That(error.Message).IsEqualTo("Injected candidate write failure.");
        _ = await Assert.That(candidate.Path).IsNotNull();
        _ = await Assert.That(File.Exists(candidate.Path)).IsFalse();
        _ = await Assert.That(File.Exists(candidate.Path + ".values")).IsFalse();
        _ = await Assert.That(store.AllocatedBackingBytes).IsEqualTo(charged);
        _ = await Assert.That(store.HasDeferredDeletions).IsFalse();
        await VerifyPrefixAsync(store, hash, 5);
        _ = await Assert.That(store.Compact(0, flushResidents: false).Published).IsTrue();
    }

    /// <summary>The actual generation fixture leaves neither compaction subdirectories nor a lease after disposal.</summary>
    [Test]
    public async Task GenerationStoreReleasesScratch()
    {
        using var root = new TempDirectory("scratch-generation");
        string path;
        using (var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root))
        {
            path = folder.Path;
            using var store = CreateStore(folder);
            store.Set(Key, CreateValue(1));
            _ = await Assert.That(store.Compact(0, flushResidents: false).Published).IsTrue();
            _ = await Assert.That(Directory.GetDirectories(path, "*-segment-*.compactions").Length).IsGreaterThan(0);
        }

        _ = await Assert.That(Directory.Exists(path)).IsFalse();
        _ = await Assert.That(File.Exists(path + ".lease")).IsFalse();
    }

    /// <summary>A reader delays publication and issued writes delay deletion after publication.</summary>
    [Test]
    public async Task ReaderAndFlushKeepOldGeneration()
    {
        using var root = new TempDirectory("scratch-generation");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root);
        using var store = CreateStore(folder);
        var hash = MemoryStore.OwnedRecords.Hash(store, Key);
        var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
        using var flush = new BlockingPoint();
        using var copy = new BlockingPoint();
        using var read = new BlockingPoint();
        segment.BeforeExtentFlush = flush.SignalAndWait;
        store.ColdReadCompleted = read.SignalAndWait;
        var oldValue = CreateValue(1, 2);
        store.Set(Key, oldValue);
        var oldExtent = Directory.GetFiles(folder.Path, "payloads-segment-*.ext-*")[0];
        var snapshot = new byte[ExtentBytes];
        var reading = Task.FromResult(-1);
        var compaction = RunAsync(() => store.Compact(0, (path, options) => OpenCandidate(path, options, copy), false, true));
        try
        {
            await flush.Entered.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            await copy.Entered.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            reading = RunAsync(() => store.Get(Key, snapshot, 0, out _, hash));
            await read.Entered.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            store.Set(Key, CreateValue(3));
            copy.Release();
            _ = await Assert.That(SpinWait.SpinUntil(() => store.MaintenanceWaiters > 0, Timeout)).IsTrue();
            _ = await Assert.That(compaction.IsCompleted).IsFalse();
            _ = await Assert.That(File.Exists(oldExtent)).IsTrue();
            read.Release();
            _ = await Assert.That(await reading.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None)).IsEqualTo(ExtentBytes);
            _ = await Assert.That(snapshot.AsSpan().SequenceEqual(oldValue)).IsTrue();
            await VerifyPublishedAsync(store, segment, compaction, hash, oldExtent);
        }
        finally
        {
            segment.BeforeExtentFlush = null;
            store.ColdReadCompleted = null;
            read.Release();
            copy.Release();
            flush.Release();
            await Task.WhenAll(reading, compaction).WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
        }

        _ = await Assert.That(SpinWait.SpinUntil(() => !segment.RetirementBusy, Timeout)).IsTrue();
        _ = await Assert.That(File.Exists(oldExtent)).IsFalse();
        _ = await Assert.That(store.AllocatedBackingBytes).IsEqualTo(store.BackingBytes);
    }

    /// <summary>A failed retiring flush remains visible during sync and shutdown while the replacement stays usable.</summary>
    [Test]
    public async Task RetiredFlushFailureKeepsNewGeneration()
    {
        const string failure = "Injected retired extent flush failure.";
        using var root = new TempDirectory("scratch-generation");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), root);
        using var store = CreateStore(folder);
        var hash = MemoryStore.OwnedRecords.Hash(store, Key);
        var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
        using var flush = new BlockingPoint();
        segment.BeforeExtentFlush = () =>
        {
            flush.SignalAndWait();
            throw new IOException(failure);
        };

        store.Set(Key, CreateValue(1));
        try
        {
            await flush.Entered.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            _ = await Assert.That(store.Compact(0, flushResidents: false).Published).IsTrue();
            segment.BeforeExtentFlush = null;
            store.Set(Key, CreateValue(2));
        }
        finally
        {
            segment.BeforeExtentFlush = null;
            flush.Release();
        }

        _ = await Assert.That(SpinWait.SpinUntil(() => !segment.RetirementBusy, Timeout)).IsTrue();
        await VerifyPrefixAsync(store, hash, 2);
        store.Set(Key, CreateValue(3));
        await VerifyPrefixAsync(store, hash, 3);
        var syncError = NodeExceptionAssert.For<IOException>().Throws(segment, static disk => disk.Sync());
        _ = await Assert.That(syncError.Message).IsEqualTo(failure);
        var disposeError = NodeExceptionAssert.For<IOException>().Throws(segment, static disk => disk.Dispose());
        _ = await Assert.That(disposeError.Message).IsEqualTo(failure);
    }

    private static MemoryStore CreateStore(ScratchDirectory folder) => MemoryStore.CreateScratch(
        new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance),
        folder.PayloadPath,
        8192,
        68L << 20,
        1,
        256L << 20);

    private static byte[] CreateValue(byte first, byte last = 0)
    {
        var value = new byte[ExtentBytes];
        value[0] = first;
        value[^1] = last;
        return value;
    }

    private static SafeFileHandle OpenCandidate(string path, FileOptions options, BlockingPoint copy)
    {
        copy.SignalAndWait();
        return File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
    }

    private static (bool Found, byte Value) ReadPrefix(MemoryStore store, ulong hash)
    {
        Span<byte> prefix = stackalloc byte[1];
        var found = MemoryStore.OwnedRecords.TryReadPrefix(store, Key, prefix, hash);
        return (found, prefix[0]);
    }

    private static Task<T> RunAsync<T>(Func<T> action) => Task.Factory.StartNew(action, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static async Task VerifyPrefixAsync(MemoryStore store, ulong hash, byte expected)
    {
        var (found, actual) = ReadPrefix(store, hash);
        _ = await Assert.That(found).IsTrue();
        _ = await Assert.That(actual).IsEqualTo(expected);
    }

    private static async Task VerifyPublishedAsync(MemoryStore store, DiskStore segment, Task<DiskStore.CompactionResult> compaction, ulong hash, string oldExtent)
    {
        var result = await compaction.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
        _ = await Assert.That(result.Published).IsTrue();
        _ = await Assert.That(segment.RetirementBusy).IsTrue();
        _ = await Assert.That(File.Exists(oldExtent)).IsTrue();
        _ = await Assert.That(store.AllocatedBackingBytes > store.BackingBytes).IsTrue();
        await VerifyPrefixAsync(store, hash, 3);
    }

    private sealed class BlockingPoint : IDisposable
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();

        internal Task Entered => _entered.Task;

        public void Dispose() => _release.Dispose();

        internal void Release() => _release.Set();

        internal void SignalAndWait()
        {
            _ = _entered.TrySetResult();
            if (!_release.Wait(Timeout, CancellationToken.None))
                throw new TimeoutException("Timed out waiting to release the scratch operation.");
        }
    }

    private sealed class Candidate
    {
        internal string? Path { get; private set; }

        internal SafeFileHandle Open(string path, FileOptions options)
        {
            Path = path;
            return File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
        }
    }
}
