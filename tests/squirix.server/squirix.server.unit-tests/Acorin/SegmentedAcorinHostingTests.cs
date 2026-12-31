using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises independent Acorin backing segments through the registered node cache.</summary>
public sealed class SegmentedAcorinHostingTests
{
    private const int OffloadedBytes = 16 << 20;
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(20);

    /// <summary>Named-cache operations reach disk while another segment is stalled.</summary>
    /// <param name="stallFlush">Whether to stall writeback instead of the foreground writer.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NamedCachesUseIndependentSegments(bool stallFlush, CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider();
        var services = TestNodeBuilder.CreateServices();
        var port = ListenPortPool.ServerUnitTests.AllocatePort();
        _ = await services.ConfigureNodeAsync(
            options => options.Uri = new Uri(NodeInvariantIndexStrings.FormatHttpsOrigin("localhost", port)),
            loadDiscoveredSettings: false,
            cancellationToken: cancellationToken);
        _ = services.AddSingleton<TimeProvider>(clock);
        await using var host = services.BuildNode();
        var cache = host.Services.GetRequiredService<ICacheOwner<StoredValue>>();
        var store = host.Services.GetRequiredService<PayloadStore>().BackingStore!;
        var routes = FindRoutes(store);
        await SpillAcrossSegmentsAsync(cache, store, routes, cancellationToken);
        await CheckBlockedSegmentAsync(cache, routes[0], (routes[1], clock), stallFlush, cancellationToken);
    }

    /// <summary>A failed scratch append on one segment cannot block publication or change the charge on another.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task IndependentBatchSurvivesBlockedAppend(CancellationToken cancellationToken)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = storage.BackingStore!;
        var routes = FindRoutes(store);
        var cache = new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>(), (storage, true));
        var left = new SlotKey(routes[0].Key.Namespace, routes[0].Key.Key);
        var right = new SlotKey(routes[1].Key.Namespace, routes[1].Key.Key);
        var blocked = cache.MutationGroupIndex(left);
        var independent = cache.MutationGroupIndex(right);
        var peer = FindPeer(cache, right, independent);
        var value = SlotValue.FromBinary(new byte[OffloadedBytes]);
        var entry = new SlotEntry<SlotValue>(value, 7).ToEntryWrite();
        using var pause = new BlockingPoint();
        routes[0].Segment.BeforeHeadPublication = () =>
        {
            pause.SignalAndWait();
            throw new ScratchCapacityException();
        };

        var stalled = StartAsync(() => cache.ApplyDecided(blocked, [new DecidedMutation<SlotValue>(left, entry)]));
        var progressing = Task.CompletedTask;
        try
        {
            await pause.Entered.WaitAsync(WaitTimeout, TimeProvider.System, cancellationToken);
            progressing = StartAsync(() => cache.ApplyDecided(independent, [new DecidedMutation<SlotValue>(right, entry), new DecidedMutation<SlotValue>(peer, entry with { Value = SlotValue.FromInteger(42) })]));
            await progressing.WaitAsync(WaitTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(stalled.IsCompleted).IsFalse();
            _ = await Assert.That(cache.GetEntry(right, cancellationToken)?.Value.Memory.Length).IsEqualTo(OffloadedBytes);
            _ = await Assert.That(cache.GetEntry(peer, cancellationToken)?.Value.Integer).IsEqualTo(42L);
        }
        finally
        {
            pause.Release();
            routes[0].Segment.BeforeHeadPublication = null;
            _ = await NodeAsyncAssert.ThrowsAsync<PressureException>(stalled, WaitTimeout, TimeProvider.System, CancellationToken.None);
            await progressing.WaitAsync(WaitTimeout, TimeProvider.System, CancellationToken.None);
        }

        _ = await Assert.That(cache.GetEntryRaw(left, cancellationToken)).IsNull();
        _ = await Assert.That(cache.EntryCount).IsEqualTo(2);
        _ = await Assert.That(cache.EstimatedBytes).IsGreaterThan(0L);
        cache.ApplyDecided(independent, [new DecidedMutation<SlotValue>(right, null), new DecidedMutation<SlotValue>(peer, null)]);
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(0L);
    }

    private static SlotKey FindPeer(NodeCache<SlotValue> cache, SlotKey key, int group)
    {
        for (var i = 0; i < 65536; i++)
        {
            var candidate = new SlotKey(key.Namespace, "peer-" + i.ToString(CultureInfo.InvariantCulture));
            if (cache.MutationGroupIndex(candidate) == group)
                return candidate;
        }

        throw new InvalidOperationException("No second key in the independent group.");
    }

    private static async Task CheckBlockedSegmentAsync(
        ICacheOwner<StoredValue> cache,
        Route blocked,
        (Route Route, FakeTimeProvider Clock) independent,
        bool stallFlush,
        CancellationToken cancellationToken)
    {
        using var pause = new BlockingPoint();
        if (stallFlush)
            blocked.Segment.BeforeExtentFlush = pause.SignalAndWait;
        else
            blocked.Segment.BeforeHeadPublication = pause.SignalAndWait;

        var stalled = StartAsync(() => cache.Set(blocked.Key, CreateEntry(10), cancellationToken));
        var progressing = Task.CompletedTask;
        try
        {
            await pause.Entered.WaitAsync(WaitTimeout, TimeProvider.System, cancellationToken);
            progressing = StartAsync(() => ExerciseIndependentCacheAsync(cache, independent.Route, independent.Clock, cancellationToken)).Unwrap();
            await progressing.WaitAsync(WaitTimeout, TimeProvider.System, cancellationToken);
            if (!stallFlush)
                _ = await Assert.That(stalled.IsCompleted).IsFalse();
        }
        finally
        {
            blocked.Segment.BeforeHeadPublication = null;
            blocked.Segment.BeforeExtentFlush = null;
            pause.Release();
            await Task.WhenAll(stalled, progressing).WaitAsync(WaitTimeout, TimeProvider.System, CancellationToken.None);
        }
    }

    private static NodeCacheEntry<StoredValue> CreateEntry(byte marker, TimeSpan? expiry = null)
    {
        var value = new byte[OffloadedBytes];
        value[0] = marker;
        value[^1] = marker;
        return new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(value), expiration: expiry);
    }

    private static async Task ExerciseIndependentCacheAsync(ICacheOwner<StoredValue> cache, Route route, FakeTimeProvider clock, CancellationToken cancellationToken)
    {
        await VerifyValueAsync(cache, route.Key, 2, cancellationToken);
        var before = route.Segment.BackingBytes;
        cache.Set(route.Key, CreateEntry(20, Lifetime), cancellationToken);
        _ = await Assert.That(route.Segment.BackingBytes > before).IsTrue();
        await VerifyValueAsync(cache, route.Key, 20, cancellationToken);
        clock.Advance(Lifetime);
        _ = await Assert.That(cache.GetValue(route.Key, cancellationToken).Found).IsFalse();

        cache.Set(route.Key, CreateEntry(21), cancellationToken);
        await VerifyValueAsync(cache, route.Key, 21, cancellationToken);
        _ = await Assert.That(cache.Remove(route.Key, cancellationToken)).IsTrue();
        _ = await Assert.That(cache.GetValue(route.Key, cancellationToken).Found).IsFalse();
    }

    private static Route[] FindRoutes(MemoryStore store)
    {
        var routes = new Route[8];
        var segments = new HashSet<DiskStore>();
        var groups = new HashSet<int>();
        Span<byte> scratch = stackalloc byte[256];
        for (var candidate = 0; candidate < 4096; candidate++)
        {
            var name = (candidate & 1) == 0 ? "scratch-first" : "scratch-second";
            var key = new CacheKey(name, candidate.ToString(CultureInfo.InvariantCulture));
            var lookup = new CacheLookupKey(key.Namespace, key.Key);
            using var encoded = new KeyedSlotIndex<StoredValue>.EncodedKey(in lookup, scratch);
            var hash = MemoryStore.OwnedRecords.Hash(store, encoded.Bytes);
            var segment = MemoryStore.ScratchMaintenance.Segment(store, hash);
            if (segments.Contains(segment) || !groups.Add(MemoryStore.OwnedRecords.GroupFor(store, hash)))
                continue;

            routes[segments.Count] = new Route(key, hash, segment);
            _ = segments.Add(segment);
            if (segments.Count == routes.Length)
                return routes;
        }

        throw new InvalidOperationException("The node did not route named-cache keys to eight independent backing segments.");
    }

    private static (int Size, bool Resident) ReadBackingSize(MemoryStore store, in Route route)
    {
        var lookup = new CacheLookupKey(route.Key.Namespace, route.Key.Key);
        using var key = new KeyedSlotIndex<StoredValue>.EncodedKey(in lookup, stackalloc byte[256]);
        var size = store.Get(key.Bytes, [], 0, out var resident, route.Hash);
        return (size, resident);
    }

    private static async Task SpillAcrossSegmentsAsync(ICacheOwner<StoredValue> cache, MemoryStore store, Route[] routes, CancellationToken cancellationToken)
    {
        for (var index = 0; index < routes.Length; index++)
        {
            var route = routes[index];
            var marker = byte.CreateChecked(index + 1);
            var before = route.Segment.BackingBytes;
            cache.Set(route.Key, CreateEntry(marker), cancellationToken);
            var (size, resident) = ReadBackingSize(store, in route);
            _ = await Assert.That(route.Segment.BackingBytes > before).IsTrue();
            _ = await Assert.That(size > OffloadedBytes).IsTrue();
            _ = await Assert.That(resident).IsFalse();
            await VerifyValueAsync(cache, route.Key, marker, cancellationToken);
        }
    }

    private static Task StartAsync(Action body) => Task.Factory.StartNew(body, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static Task<Task> StartAsync(Func<Task> body) => Task.Factory.StartNew(body, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static async Task VerifyValueAsync(ICacheOwner<StoredValue> cache, CacheKey key, byte marker, CancellationToken cancellationToken)
    {
        var result = cache.GetValue(key, cancellationToken);
        _ = await Assert.That(result.Found).IsTrue();
        var memory = result.Value.Memory;
        _ = await Assert.That(memory.Length).IsEqualTo(OffloadedBytes);
        _ = await Assert.That(memory.Span[0]).IsEqualTo(marker);
        _ = await Assert.That(memory.Span[^1]).IsEqualTo(marker);
    }

    private readonly record struct Route(CacheKey Key, ulong Hash, DiskStore Segment);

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
            if (!_release.Wait(WaitTimeout, CancellationToken.None))
                throw new TimeoutException("Timed out waiting to release the blocked Acorin segment.");
        }
    }
}
