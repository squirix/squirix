using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks scratch read admission under pressure and invalidation of clean copies.</summary>
public sealed class ReadCacheTests
{
    /// <summary>Only a repeated cold lookup earns a copy, without spilling another record.</summary>
    [Test]
    public async Task RepeatedReadKeepsDirtySlots()
    {
        using var scratchRoot = new TempDirectory("scratch");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), scratchRoot);
        using var store = CreateFullStore(folder);
        var before = store.BackingBytes;
        for (var i = 0; i < 3; i++)
        {
            var matches = ReadValue(store, 0, out var fromRam);
            _ = await Assert.That(matches).IsTrue();
            _ = await Assert.That(fromRam).IsEqualTo(i == 2);
        }

        for (var i = 0; i < 32; i++)
        {
            _ = store.Get(BitConverter.GetBytes(i), [], 0, out var resident);
            _ = await Assert.That(resident).IsTrue();
        }

        _ = await Assert.That(store.BackingBytes).IsEqualTo(before);
        _ = await Assert.That(store.Get("cold"u8, [], 0, out var hit)).IsEqualTo(5);
        _ = await Assert.That(hit).IsTrue();
    }

    /// <summary>Retained records survive overwrite and removal without becoming visible again.</summary>
    [Test]
    public async Task OwnedCopySurvivesReplacementAndRemoval()
    {
        using var scratchRoot = new TempDirectory("scratch");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), scratchRoot);
        using var store = CreateFullStore(folder);
        var reads = 0;
        store.ColdReadCompleted = () => reads++;
        _ = MemoryStore.OwnedRecords.Read(store, "cold"u8, 0);
        _ = MemoryStore.OwnedRecords.Read(store, "cold"u8, 0);
        var before = reads;
        var retained = MemoryStore.OwnedRecords.Read(store, "cold"u8, 0);
        _ = await Assert.That(reads).IsEqualTo(before);
        _ = await Assert.That(ReadsPrefix(store)).IsTrue();
        MemoryStore.OwnedRecords.Set(store, "cold"u8, "ne"u8, "wer"u8);
        Fill(store, 32);
        var current = MemoryStore.OwnedRecords.Read(store, "cold"u8, 0);
        _ = await Assert.That(current.AsSpan().SequenceEqual("newer"u8)).IsTrue();
        _ = MemoryStore.OwnedRecords.Read(store, "cold"u8, 0);
        store.Remove("cold"u8);
        _ = await Assert.That(MemoryStore.OwnedRecords.Read(store, "cold"u8, 0).Array).IsNull();
        _ = await Assert.That(retained.AsSpan().SequenceEqual("value"u8)).IsTrue();
    }

    /// <summary>An expired backing value cannot survive in the copy cache.</summary>
    [Test]
    public async Task ExpiringRecordRespectsDeadline()
    {
        using var scratchRoot = new TempDirectory("scratch");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), scratchRoot);
        using var store = CreateFullStore(folder, 12);
        for (var i = 0; i < 3; i++)
            _ = await Assert.That(ReadValue(store, 11, out _)).IsTrue();
        _ = await Assert.That(store.Get("cold"u8, [], 12, out _)).IsEqualTo(-1);
    }

    /// <summary>A delayed admission cannot publish the old value after a concurrent overwrite.</summary>
    [Test]
    public async Task OverwriteWinsDuringAdmission()
    {
        using var scratchRoot = new TempDirectory("scratch");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), scratchRoot);
        using var store = CreateFullStore(folder);
        _ = ReadValue(store, 0, out _);
        using var release = new ManualResetEventSlim();
        var captured = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(10);
        store.ColdReadCompleted = () =>
        {
            captured.SetResult();
            if (!release.Wait(timeout, CancellationToken.None))
                throw new TimeoutException();
        };
        bool returnedOldValue;
        var read = Task.Factory.StartNew(
            () => ReadValue(store, 0, out _),
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
        try
        {
            await captured.Task.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);
            store.Set("cold"u8, "newer"u8);
        }
        finally
        {
            store.ColdReadCompleted = null;
            release.Set();
            returnedOldValue = await read;
        }

        _ = await Assert.That(returnedOldValue).IsFalse();
        Fill(store, 32);
        var current = MemoryStore.OwnedRecords.Read(store, "cold"u8, 0);
        _ = await Assert.That(current.AsSpan().SequenceEqual("newer"u8)).IsTrue();
    }

    /// <summary>Full keys distinguish colliding records and evicted buffers stay immutable.</summary>
    [Test]
    public async Task BucketEvictionPreservesOwnedCopies()
    {
        var budget = 2L << 20;
        var cache = ReadCache.CreateIfAffordable(1, ref budget)!;
        _ = await Assert.That(budget).IsEqualTo(0L);
        _ = await Assert.That(ReadCache.CreateIfAffordable(1, ref budget)).IsNull();
        cache.Remember(0, 7, "one"u8, "first"u8);
        var retained = cache.Find(0, 7, "one"u8);
        cache.Remember(0, 7, "two"u8, "second"u8);
        cache.Remember(0, 7, "three"u8, "third"u8);
        cache.Remember(0, 7, "four"u8, "fourth"u8);
        cache.Remember(0, 7, "five"u8, "fifth"u8);
        _ = await Assert.That(cache.Find(0, 7, "five"u8).Array).IsNull();
        cache.Remember(0, 7, "five"u8, "fifth"u8);
        _ = await Assert.That(cache.Find(0, 7, "five"u8).AsSpan().SequenceEqual("fifth"u8)).IsTrue();
        _ = await Assert.That(cache.Find(0, 7, "one"u8).Array).IsNull();
        _ = await Assert.That(retained.AsSpan().SequenceEqual("first"u8)).IsTrue();
        _ = await Assert.That(cache.Find(0, 7, "two"u8).AsSpan().SequenceEqual("second"u8)).IsTrue();
        cache.Remember(0, 7, "large"u8, new byte[2048]);
        _ = await Assert.That(cache.Find(0, 7, "large"u8).Array).IsNull();
    }

    /// <summary>A rotating scan retains useful copies without permanently freezing a full bucket.</summary>
    [Test]
    public async Task ScanAllowsHitsAndAdmitsNewKeys()
    {
        var budget = 2L << 20;
        var cache = ReadCache.CreateIfAffordable(1, ref budget)!;
        var hits = 0;
        for (var i = 0; i < 16; i++)
        {
            var hash = ulong.CreateChecked(i % 8);
            var key = BitConverter.GetBytes(hash);
            if (cache.Find(0, hash, key).Array == null)
                cache.Remember(0, hash, key, key);
            else
                hits++;
        }

        _ = await Assert.That(hits).IsGreaterThan(0);
        _ = await Assert.That(cache.Find(0, 7, BitConverter.GetBytes(7UL)).Array).IsNotNull();
    }

    /// <summary>Removing an entry frees its slot without evicting an unrelated key.</summary>
    [Test]
    public async Task VacancyTakesPriorityOverReplacement()
    {
        var budget = 2L << 20;
        var cache = ReadCache.CreateIfAffordable(1, ref budget)!;
        cache.Remember(0, 1, "a"u8, "one"u8);
        cache.Remember(0, 2, "b"u8, "two"u8);
        cache.Remember(0, 3, "c"u8, "three"u8);
        cache.Remember(0, 4, "d"u8, "four"u8);
        cache.Forget(0, 3, "c"u8);
        cache.Remember(0, 5, "e"u8, "five"u8);
        _ = await Assert.That(cache.Find(0, 1, "a"u8).Array).IsNotNull();
        _ = await Assert.That(cache.Find(0, 5, "e"u8).Array).IsNotNull();
    }

    private static bool ReadsPrefix(MemoryStore store)
    {
        Span<byte> prefix = stackalloc byte[3];
        return MemoryStore.OwnedRecords.TryReadPrefix(store, "cold"u8, prefix) && prefix.SequenceEqual("val"u8);
    }

    private static bool ReadValue(MemoryStore store, long now, out bool resident)
    {
        Span<byte> buffer = stackalloc byte[5];
        return store.Get("cold"u8, buffer, now, out resident) == buffer.Length && buffer.SequenceEqual("value"u8);
    }

    private static MemoryStore CreateFullStore(ScratchDirectory folder, long expiry = 0)
    {
        var store = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder.Path, "records"), 64, 128L << 20, 1);
        store.Set("cold"u8, "value"u8, expiry);
        Fill(store);
        return store;
    }

    private static void Fill(MemoryStore store, int start = 0)
    {
        for (var i = 0; i < 32; i++)
            store.Set(BitConverter.GetBytes(start + i), "dirty"u8);
    }
}
