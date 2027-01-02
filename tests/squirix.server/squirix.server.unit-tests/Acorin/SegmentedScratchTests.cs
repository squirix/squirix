using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Staging;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises the eight backing segments through the production scratch engine.</summary>
public sealed class SegmentedScratchTests
{
    private const int OffloadedBytes = 64 << 20;
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    /// <summary>All eight segments spill records and reconcile their live bytes after compaction.</summary>
    [Test]
    public async Task CompactionPreservesSpilledValues()
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        var routes = FindRoutes(store);
        var payload = new byte[4096];
        foreach (var route in routes)
            store.Set(route.Key, payload);

        store.Flush();
        foreach (var route in routes)
        {
            route.Key.CopyTo(payload, 0);
            MemoryStore.OwnedRecords.Set(store, route.Key, [0x00, 0xff], payload, route.Hash);
        }

        store.Flush();
        var before = store.AllocatedBackingBytes;
        var compaction = store.Compact(0, flushResidents: false);
        _ = await Assert.That(compaction.Published).IsTrue();
        _ = await Assert.That(SpinWait.SpinUntil(() => HasRetiredEverySegment(routes), Timeout)).IsTrue();

        var backingBytes = 0L;
        foreach (var route in routes)
        {
            var destination = new byte[payload.Length + 2];
            var size = route.Segment.GetUnderResidentStripe(route.Hash, route.Key, destination, 0, out _);
            _ = await Assert.That(size).IsEqualTo(destination.Length);
            _ = await Assert.That(ReadsPrefix(store, in route, [0x00, 0xff])).IsTrue();
            _ = await Assert.That(destination.AsSpan(0, 2).SequenceEqual<byte>([0x00, 0xff])).IsTrue();
            _ = await Assert.That(destination.AsSpan(2, route.Key.Length).SequenceEqual(route.Key)).IsTrue();
            backingBytes += route.Segment.BackingBytes;
        }

        _ = await Assert.That(store.AllocatedBackingBytes).IsEqualTo(backingBytes);
        _ = await Assert.That(backingBytes < before).IsTrue();
    }

    /// <summary>A full volume during flush isolates one segment and allows committed writes to fall back.</summary>
    [Test]
    public async Task FullVolumeFaultIsScopedToOneSegment()
    {
        const string failure = "Injected full volume during flush.";
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        var routes = FindRoutes(store);
        var first = routes[0];
        var second = routes[1];
        first.Segment.BeforeExtentFlush = static () => throw new IOException(
            failure,
            OperatingSystem.IsWindows() ? ScratchCapacityException.WindowsDiskFull : ScratchCapacityException.UnixNoSpace);

        first.Segment.Set(first.Hash, first.Key, new byte[4 << 20], 0);
        var sync = NodeExceptionAssert.For<IOException>().Throws(first.Segment, static segment => segment.Sync());
        _ = await Assert.That(sync.Message).IsEqualTo(failure);
        _ = NodeExceptionAssert.For<IOException>().Throws(first, static route => _ = route.Segment.GetUnderResidentStripe(route.Hash, route.Key, [], 0, out _));
        var rejected = NodeExceptionAssert.For<ScratchCapacityException>().Throws(first, static route => route.Segment.Set(route.Hash, route.Key, "new"u8, 0));
        _ = await Assert.That(rejected.SegmentUnavailable).IsTrue();

        _ = await Assert.That(payloads.TryWriteKeyed(first.Key, [], new byte[OffloadedBytes], true, first.Hash)).IsFalse();
        _ = await Assert.That(payloads.TryWriteKeyed(second.Key, [], "healthy"u8, true, second.Hash)).IsTrue();

        second.Segment.Set(second.Hash, second.Key, new byte[1 << 20], 0);
        _ = await Assert.That(MemoryStore.ScratchMaintenance.Run(store, 0).Published).IsTrue();
        _ = await Assert.That(second.Segment.GetUnderResidentStripe(second.Hash, second.Key, [], 0, out _)).IsEqualTo(1 << 20);

        var shutdown = NodeExceptionAssert.For<IOException>().Throws(first.Segment, static segment => segment.Dispose());
        _ = await Assert.That(shutdown.Message).IsEqualTo(failure);
    }

    /// <summary>Private scratch mirrors are charged once and the resident layout retains its capacity.</summary>
    [Test]
    public async Task LayoutChargesMirrorsOnce()
    {
        using var folder = new TempDirectory("acorin");
        using var legacy = MemoryStore.CreateScratch(new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance), Path.Join(folder, "legacy"), 8192, 128L << 20, 1024);
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), scratchRoot: folder);
        var segmented = payloads.BackingStore!.LayoutBudget;
        var original = legacy.LayoutBudget;
        _ = await Assert.That(original.ScratchMirrorBytes).IsEqualTo(0L);
        _ = await Assert.That(segmented.ScratchMirrorBytes).IsEqualTo(64L << 20);
        _ = await Assert.That(segmented.HotCapacityCharge).IsEqualTo(original.HotCapacityCharge);
        _ = await Assert.That(segmented.Slots).IsEqualTo(original.Slots);
        _ = await Assert.That(segmented.SlotSize).IsEqualTo(original.SlotSize);
        _ = await Assert.That(segmented.Total).IsEqualTo(segmented.RuntimeReserve + segmented.FileCacheReserve + segmented.FixedState + segmented.HotCapacityCharge);
        _ = await Assert.That(segmented.Total - original.Total).IsEqualTo(segmented.FixedState - original.FixedState);
    }

    /// <summary>Hashes map to the segment selected by their resident lock group for small and large layouts.</summary>
    /// <param name="maxSets">Maximum resident sets for this layout.</param>
    /// <param name="expectedSegments">The number of segments reachable through those groups.</param>
    [Test]
    [Arguments(1, 1)]
    [Arguments(17, 2)]
    [Arguments(128, 8)]
    public async Task RoutesMatchResidentGroups(int maxSets, int expectedSegments)
    {
        using var scratchRoot = new TempDirectory("scratch");
        using var folder = ScratchDirectory.Create(new DiagnosticSinkAdapter(NullLogger<ScratchDirectory>.Instance), scratchRoot);
        using var store = MemoryStore.CreateScratch(
            new DiagnosticSinkAdapter(NullLogger<MemoryStore>.Instance),
            Path.Join(folder.Path, "routing"),
            8192,
            128L << 20,
            maxSets,
            256L << 20);
        var expected = new Dictionary<int, DiskStore>();
        var observed = new HashSet<DiskStore>();
        for (var value = 0; value < 1024; value++)
        {
            var hash = MemoryStore.OwnedRecords.Hash(store, BitConverter.GetBytes(value));
            var group = MemoryStore.OwnedRecords.GroupFor(store, hash) & 7;
            var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
            if (expected.TryAdd(group, segment))
                _ = await Assert.That(observed.Add(segment)).IsTrue();
            else
                _ = await Assert.That(ReferenceEquals(expected[group], segment)).IsTrue();
        }

        _ = await Assert.That(observed.Count).IsEqualTo(expectedSegments);
    }

    /// <summary>The first segment's backing allocation reduces the write budget available to the second segment.</summary>
    [Test]
    public async Task ScratchQuotaIsSharedAcrossSegments()
    {
        const long budget = 128L << 20;
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance), budget);
        var store = payloads.BackingStore!;
        var routes = FindRoutes(store);
        var first = routes[0];
        var second = routes[1];
        var value = new byte[OffloadedBytes];
        store.Set(second.Key, "before"u8);
        store.Flush();
        store.Set(first.Key, value);
        var allocated = store.AllocatedBackingBytes;

        _ = NodeExceptionAssert.For<ScratchCapacityException>().Throws((Store: store, second.Key, Value: value), static state => state.Store.Set(state.Key, state.Value));

        _ = await Assert.That(store.AllocatedBackingBytes).IsEqualTo(allocated);
        _ = await Assert.That(allocated is > OffloadedBytes and < budget).IsTrue();
        _ = await Assert.That(store.Get(first.Key, [], 0, out var resident)).IsEqualTo(OffloadedBytes);
        _ = await Assert.That(resident).IsFalse();
        var previous = MemoryStore.OwnedRecords.Read(store, second.Key, 0, second.Hash);
        _ = await Assert.That(previous.AsSpan().SequenceEqual("before"u8)).IsTrue();
    }

    /// <summary>A large keyed write stores the entire record without allocating a contiguous copy.</summary>
    [Test]
    public async Task LargeKeyedWriteAvoidsPayloadCopy()
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        const byte marker = 42;
        byte[] prefix = [0x00, 0x7f, 0xff];
        var buffer = new byte[prefix.Length + OffloadedBytes];
        buffer.AsSpan(0, OffloadedBytes).Fill(marker);
        var before = GC.GetAllocatedBytesForCurrentThread();
        MemoryStore.OwnedRecords.Set(store, "large"u8, prefix, buffer.AsSpan(0, OffloadedBytes));
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        store.Flush();
        Array.Clear(buffer);
        var size = store.Get("large"u8, buffer, 0, out var resident);
        var validPrefix = buffer.AsSpan().StartsWith(prefix);
        var validPayload = !buffer.AsSpan(prefix.Length).ContainsAnyExcept(marker);

        _ = await Assert.That(allocated).IsLessThan(long.CreateChecked(OffloadedBytes));
        _ = await Assert.That(resident).IsFalse();
        _ = await Assert.That(size).IsEqualTo(buffer.Length);
        _ = await Assert.That(validPrefix).IsTrue();
        _ = await Assert.That(validPayload).IsTrue();
    }

    /// <summary>One segment can spill, read and sync while another segment's flush is blocked.</summary>
    [Test]
    public async Task StalledSegmentDoesNotBlockAnotherSegment()
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        var routes = FindRoutes(store);
        var first = routes[0];
        var second = routes[1];
        var value = new byte[OffloadedBytes];
        "offloaded"u8.CopyTo(value);
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        first.Segment.BeforeExtentFlush = () =>
        {
            _ = entered.TrySetResult();
            if (!release.Wait(Timeout, CancellationToken.None))
                throw new TimeoutException("Timed out waiting to release the stalled segment.");
        };

        var firstWrite = Task.Factory.StartNew(() => store.Set(first.Key, value), CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        var secondWrite = Task.CompletedTask;
        try
        {
            await entered.Task.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            secondWrite = Task.Factory.StartNew(
                () =>
                {
                    store.Set(second.Key, value);
                    second.Segment.Sync();
                },
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);

            await secondWrite.WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            var size = store.Get(second.Key, [], 0, out var resident, second.Hash);
            _ = await Assert.That(size).IsEqualTo(OffloadedBytes);
            _ = await Assert.That(resident).IsFalse();
            _ = await Assert.That(ReadsPrefix(store, in second, "offloaded"u8)).IsTrue();
        }
        finally
        {
            release.Set();
            await Task.WhenAll(firstWrite, secondWrite).WaitAsync(Timeout, TimeProvider.System, CancellationToken.None);
            first.Segment.BeforeExtentFlush = null;
        }

        _ = await Assert.That(store.Get(first.Key, [], 0, out _)).IsEqualTo(OffloadedBytes);
    }

    private static KeyRoute[] FindRoutes(MemoryStore store)
    {
        var routes = new KeyRoute[8];
        var segments = new HashSet<DiskStore>();
        var groups = new HashSet<int>();
        for (var candidate = 0; candidate < 4096; candidate++)
        {
            var key = BitConverter.GetBytes(candidate);
            var hash = MemoryStore.OwnedRecords.Hash(store, key);
            var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
            if (segments.Contains(segment) || !groups.Add(MemoryStore.OwnedRecords.GroupFor(store, hash)))
                continue;

            routes[segments.Count] = new KeyRoute(key, hash, segment);
            _ = segments.Add(segment);
            if (segments.Count == routes.Length)
                return routes;
        }

        throw new InvalidOperationException("The payload store did not expose eight independent scratch segments.");
    }

    private static bool HasRetiredEverySegment(KeyRoute[] routes)
    {
        foreach (var route in routes)
        {
            if (route.Segment.RetirementBusy)
                return false;
        }

        return true;
    }

    private static bool ReadsPrefix(MemoryStore store, in KeyRoute route, ReadOnlySpan<byte> expected)
    {
        Span<byte> prefix = stackalloc byte[expected.Length];
        return MemoryStore.OwnedRecords.TryReadPrefix(store, route.Key, prefix, route.Hash) && prefix.SequenceEqual(expected);
    }

    private readonly record struct KeyRoute(byte[] Key, ulong Hash, DiskStore Segment);
}
