using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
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
    private static readonly TimeSpan WaitTimeout = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan Lifetime = TimeSpan.FromSeconds(1);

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

    private static async Task SpillAcrossSegmentsAsync(
        ICacheOwner<StoredValue> cache,
        MemoryStore store,
        Route[] routes,
        CancellationToken cancellationToken)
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

    private static async Task ExerciseIndependentCacheAsync(
        ICacheOwner<StoredValue> cache,
        Route route,
        FakeTimeProvider clock,
        CancellationToken cancellationToken)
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

    private static async Task VerifyValueAsync(ICacheOwner<StoredValue> cache, CacheKey key, byte marker, CancellationToken cancellationToken)
    {
        var result = cache.GetValue(key, cancellationToken);
        _ = await Assert.That(result.Found).IsTrue();
        var memory = result.Value.Memory;
        _ = await Assert.That(memory.Length).IsEqualTo(OffloadedBytes);
        _ = await Assert.That(memory.Span[0]).IsEqualTo(marker);
        _ = await Assert.That(memory.Span[^1]).IsEqualTo(marker);
    }

    private static NodeCacheEntry<StoredValue> CreateEntry(byte marker, TimeSpan? expiry = null)
    {
        var value = new byte[OffloadedBytes];
        value[0] = marker;
        value[^1] = marker;
        return new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(value), expiration: expiry);
    }

    private static Task StartAsync(Action body) =>
        Task.Factory.StartNew(body, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static Task<Task> StartAsync(Func<Task> body) =>
        Task.Factory.StartNew(body, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static (int Size, bool Resident) ReadBackingSize(MemoryStore store, in Route route)
    {
        var lookup = new CacheLookupKey(route.Key.Namespace, route.Key.Key);
        using var key = new KeyedSlotIndex<StoredValue>.EncodedKey(in lookup, stackalloc byte[256]);
        var size = store.Get(key.Bytes, [], 0, out var resident, route.Hash);
        return (size, resident);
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

    private readonly record struct Route(CacheKey Key, ulong Hash, DiskStore Segment);

    private sealed class BlockingPoint : IDisposable
    {
        private readonly ManualResetEventSlim _release = new();
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);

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
