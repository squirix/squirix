using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Tests maintenance decisions under segmented scratch quota pressure.</summary>
public sealed class ScratchPressureTests
{
    /// <summary>A candidate that exceeds the remaining quota does not prevent a different segment from reclaiming space.</summary>
    [Test]
    public async Task MaintenanceSkipsOverQuotaCandidate()
    {
        using var root = new TempDirectory("acorin");
        const long budget = 48L << 20;
        using var store = MemoryStore.CreateScratch(
            new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance),
            Path.Join(root, "payloads"),
            8192,
            128L << 20,
            128,
            budget);
        var largeHash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var large = MemoryStore.ScratchMaintenance.Segment(store, largeHash);
        var (smallKey, smallHash, small) = FindAnotherSegment(store, large);
        large.Set(largeHash, [0], new byte[24 << 20], 0);
        var overwritten = new byte[2 << 20];
        small.Set(smallHash, [smallKey], overwritten, 0);
        small.Set(smallHash, [smallKey], overwritten, 0);
        var largeBefore = large.BackingBytes;
        var smallBefore = small.BackingBytes;

        var result = MemoryStore.ScratchMaintenance.Run(store, 0);

        _ = await Assert.That(result.Published).IsTrue();
        _ = await Assert.That(large.BackingBytes).IsEqualTo(largeBefore);
        _ = await Assert.That(small.BackingBytes).IsLessThan(smallBefore);
        _ = await Assert.That(store.AllocatedBackingBytes).IsLessThan(budget);
        _ = await Assert.That(store.Get([0], [], 0, out _)).IsEqualTo(24 << 20);
        _ = await Assert.That(store.Get([smallKey], [], 0, out _)).IsEqualTo(overwritten.Length);
    }

    /// <summary>Pressure maintenance examines another segment when a larger candidate contains only live records.</summary>
    [Test]
    public async Task PressureSearchesPastLiveSegment()
    {
        using var scratchRoot = new TempDirectory("scratch");
        using var root = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), scratchRoot);
        using var store = MemoryStore.CreateScratch(
            new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance),
            Path.Join(root.Path, "payloads"),
            8192,
            128L << 20,
            128,
            80L << 20);
        var largeHash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var large = MemoryStore.ScratchMaintenance.Segment(store, largeHash);
        var (smallKey, smallHash, small) = FindAnotherSegment(store, large);
        large.Set(largeHash, [0], new byte[24 << 20], 0);
        var overwritten = new byte[2 << 20];
        small.Set(smallHash, [smallKey], overwritten, 0);
        small.Set(smallHash, [smallKey], overwritten, 0);
        var liveCopied = false;
        large.BeforeScratchCandidateWrite = () => liveCopied = true;
        var smallBefore = small.BackingBytes;

        var result = MemoryStore.ScratchMaintenance.Run(store, 0, true);

        _ = await Assert.That(liveCopied).IsTrue();
        _ = await Assert.That(result.Published).IsTrue();
        _ = await Assert.That(small.BackingBytes).IsLessThan(smallBefore);
        _ = await Assert.That(store.Get([0], [], 0, out _)).IsEqualTo(24 << 20);
        _ = await Assert.That(store.Get([smallKey], [], 0, out _)).IsEqualTo(overwritten.Length);
    }

    /// <summary>A cache overwrite proceeds after overlapping scratch compaction releases quota.</summary>
    /// <exception cref="TimeoutException">The compactor did not reach the copy barrier or was not released.</exception>
    [Test]
    [NotInParallel]
    public async Task OverwriteWaitsForQuotaReclamation()
    {
        const long budget = 160L << 20;
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), budget);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: payloads);
        var store = payloads.BackingStore!;
        var key = SlotKey.Default("key");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("original")), CancellationToken.None);
        var segment = PrepareReclamation(store);
        var before = store.AllocatedBackingBytes;
        _ = await Assert.That(before).IsEqualTo(store.BackingBytes);
        _ = await Assert.That(before).IsGreaterThan(budget - (128L << 20));
        using var release = new ManualResetEventSlim();
        using var copying = new ManualResetEventSlim();
        var timeout = TimeSpan.FromSeconds(10);
        segment.BeforeScratchCandidateWrite = HoldCandidate;
        var started = Environment.TickCount64;
        var write = Task.Factory.StartNew(Overwrite, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        bool pending;
        try
        {
            // Both workers have dedicated threads. Do not queue the release behind unrelated pool work.
            if (!copying.Wait(timeout, CancellationToken.None))
                throw new TimeoutException("The scratch compactor did not reach the candidate write.");
            pending = !write.IsCompleted;
        }
        finally
        {
            release.Set();
            await write.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
        }

        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(store.AllocatedBackingBytes).IsLessThan(before);
        _ = await Assert.That(cache.GetValue(key, CancellationToken.None).Value.Memory.Span.SequenceEqual("replacement"u8)).IsTrue();
        return;

        void Overwrite()
        {
            try
            {
                cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("replacement")), CancellationToken.None);
            }
            catch (PressureException error)
            {
                Console.WriteLine($"Overwrite refused after {Environment.TickCount64 - started} ms: limit={error.BackingWriteLimit}, allocated={store.AllocatedBackingBytes}, published={store.BackingBytes}, released={release.IsSet}, retiring={segment.RetirementBusy}");
                throw;
            }
        }

        void HoldCandidate()
        {
            copying.Set();
            if (!release.Wait(timeout, CancellationToken.None))
                throw new TimeoutException("The scratch compaction candidate was not released.");
        }
    }

    /// <summary>An overwrite can retry when another writer uses its space between preflight and reservation.</summary>
    [Test]
    [NotInParallel]
    public async Task OverwriteRetriesAfterQuotaRace()
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), 160L << 20);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: payloads);
        var store = payloads.BackingStore!;
        var key = SlotKey.Default("key");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("original")), CancellationToken.None);
        var hash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
        var replacement = new byte[48 << 20];
        replacement[0] = 7;
        var attempts = 0;
        var filled = 0L;
        var started = Environment.TickCount64;
        store.ResidentWriteLocked = FillAfterPreflight;

        try
        {
            cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromBinary(replacement)), CancellationToken.None);
        }
        catch (PressureException error)
        {
            var elapsed = Environment.TickCount64 - started;
            Console.WriteLine($"Quota race refused after {elapsed} ms: attempts={attempts}, limit={error.BackingWriteLimit}, filled={filled}, allocated={store.AllocatedBackingBytes}, published={store.BackingBytes}, retiring={segment.RetirementBusy}");
            throw;
        }
        finally
        {
            store.ResidentWriteLocked = null;
        }

        _ = await Assert.That(filled + replacement.Length).IsGreaterThan(store.ScratchAppendLimit);
        _ = await Assert.That(attempts).IsGreaterThan(1);

        var current = cache.GetValue(key, CancellationToken.None);
        _ = await Assert.That(current.Value.Memory.Length).IsEqualTo(replacement.Length);
        _ = await Assert.That(current.Value.Memory.Span[0]).IsEqualTo(byte.CreateChecked(7));
        _ = await Assert.That(store.AllocatedBackingBytes).IsLessThan(store.ScratchAppendLimit);
        return;

        void FillAfterPreflight(int group)
        {
            _ = group;
            if (++attempts != 1)
                return;

            var overwritten = new byte[25 << 20];
            for (var i = 0; i < 4; i++)
                segment.Set(hash, [0], overwritten, 0);

            // Finish the competing writer's I/O before the failed reservation starts the retry budget.
            // All four records are still charged. Only compaction can make the retry fit.
            segment.Sync();
            filled = store.AllocatedBackingBytes;
            started = Environment.TickCount64;
        }
    }

    /// <summary>Live bytes keep their charge and retain the existing value when a write cannot be admitted.</summary>
    [Test]
    public async Task LiveBytesStillRejectOverQuotaOverwrite()
    {
        const long budget = 160L << 20;
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), budget);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: payloads);
        var store = payloads.BackingStore!;
        var key = SlotKey.Default("key");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("original")), CancellationToken.None);
        var hash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
        segment.Set(hash, [0], new byte[36 << 20], 0);

        _ = NodeExceptionAssert.For<PressureException>().Throws(
            (cache, key),
            static state => state.cache.Set(state.key, new SlotEntry<SlotValue>(SlotValue.FromText("replacement")), CancellationToken.None));

        _ = await Assert.That(cache.GetValue(key, CancellationToken.None).Value.Memory.Span.SequenceEqual("original"u8)).IsTrue();
        _ = await Assert.That(store.Get([0], [], 0, out _)).IsEqualTo(36 << 20);
    }

    /// <summary>Background maintenance releases its lock attempts while a writer in another segment stalls.</summary>
    /// <param name="groupAlreadyHeld">Whether the writer entered through a shared cache group.</param>
    /// <exception cref="TimeoutException">Thrown when the blocked writer is not released.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task StalledWriterDoesNotHoldMaintenance(bool groupAlreadyHeld)
    {
        using var root = new TempDirectory("acorin");
        var diagnosticSinkAdapter = new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance);
        using var store = MemoryStore.CreateScratch(diagnosticSinkAdapter, Path.Join(root, "payloads"), 8192, 128L << 20, 128, 1L << 30);
        var firstHash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var first = MemoryStore.ScratchMaintenance.Segment(store, firstHash);
        var (secondKey, secondHash, second) = FindAnotherSegment(store, first);
        first.Set(firstHash, [0], "first"u8, 0);
        second.Set(secondHash, [secondKey], "second"u8, 0);

        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(5);
        first.BeforeHeadPublication = Stall;
        var writer = Task.Factory.StartNew(Remove, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            await entered.Task.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
            await AssertMaintenancePublishesAsync(store, secondKey, timeout);
        }
        finally
        {
            release.Set();
            await writer.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
        }

        _ = await Assert.That(MemoryStore.ScratchMaintenance.Run(store, 0).Published).IsTrue();
        return;

        void Remove()
        {
            if (groupAlreadyHeld)
            {
                var group = MemoryStore.OwnedRecords.GroupFor(store, firstHash);
                using var held = MemoryStore.OwnedRecords.GroupLock(store, group)!.EnterScope();
                store.Remove([0], firstHash);
            }
            else
            {
                store.Remove([0], firstHash);
            }
        }

        void Stall()
        {
            entered.SetResult();
            if (!release.Wait(TimeSpan.FromSeconds(15), CancellationToken.None))
                throw new TimeoutException("The blocked scratch writer was not released.");
        }
    }

    /// <summary>Cold reads in another segment proceed during reconciliation and publication of changed records.</summary>
    /// <exception cref="TimeoutException">Thrown when the blocked delta write is not released.</exception>
    [Test]
    public async Task DeltaWriteDoesNotHoldOtherSegments()
    {
        using var root = new TempDirectory("acorin");
        var diagnosticSinkAdapter = new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance);
        using var store = MemoryStore.CreateScratch(diagnosticSinkAdapter, Path.Join(root, "payloads"), 8192, 128L << 20, 128, 1L << 30);
        var firstHash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var first = MemoryStore.ScratchMaintenance.Segment(store, firstHash);
        var (secondKey, secondHash, second) = FindAnotherSegment(store, first);
        first.Set(firstHash, [0], "first"u8, 0);
        first.Set(firstHash, [0], "latest"u8, 0);
        second.Set(secondHash, [secondKey], "second"u8, 0);

        using var release = new ManualResetEventSlim();
        var writingDelta = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(5);
        var applyingDelta = false;
        first.BeforeScratchCandidateWrite = OnCandidateWrite;
        var worker = Task.Factory.StartNew(() => MemoryStore.ScratchMaintenance.Run(store, 0), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            await writingDelta.Task.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
            var read = Task.Factory.StartNew(() => store.Get([secondKey], [], 0, out _), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            var size = await read.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
            _ = await Assert.That(size).IsEqualTo("second"u8.Length);
        }
        finally
        {
            release.Set();
            var completed = await worker.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
            _ = await Assert.That(completed.Published).IsTrue();
        }

        _ = await Assert.That(store.Get([0], [], 0, out _)).IsEqualTo(-1);
        return;

        void OnCandidateWrite()
        {
            if (!applyingDelta)
            {
                applyingDelta = true;
                store.Remove([0], firstHash);
                return;
            }

            writingDelta.SetResult();
            if (!release.Wait(TimeSpan.FromSeconds(15), CancellationToken.None))
                throw new TimeoutException("The scratch delta write was not released.");
        }
    }

    private static DiskStore PrepareReclamation(MemoryStore store)
    {
        var hash = MemoryStore.OwnedRecords.Hash(store, [0]);
        var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
        var overwritten = new byte[4 << 20];
        for (var i = 0; i < 10; i++)
            segment.Set(hash, [0], overwritten, 0);

        // Drain setup writes before starting the pressure budget. Retirement must still
        // close the old generation and release its full reservation during the overwrite.
        segment.Sync();
        return segment;
    }

    private static async Task AssertMaintenancePublishesAsync(MemoryStore store, byte secondKey, TimeSpan timeout)
    {
        var maintenance = Task.Factory.StartNew(
            () => MemoryStore.ScratchMaintenance.Run(store, 0),
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
        var blocked = await maintenance.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
        _ = await Assert.That(blocked.Published).IsTrue();
        var read = Task.Factory.StartNew(() => store.Get([secondKey], [], 0, out _), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        var size = await read.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
        _ = await Assert.That(size).IsEqualTo("second"u8.Length);
    }

    private static (byte Key, ulong Hash, DiskStore Store) FindAnotherSegment(MemoryStore store, DiskStore excluded)
    {
        Span<byte> key = stackalloc byte[1];
        for (var i = 1; i <= byte.MaxValue; i++)
        {
            key[0] = byte.CreateChecked(i);
            var hash = MemoryStore.OwnedRecords.Hash(store, key);
            var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
            if (!ReferenceEquals(excluded, segment))
                return (key[0], hash, segment);
        }

        throw new InvalidOperationException("A different scratch segment was not found.");
    }
}
