using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App.Decorators;

/// <summary>Unit tests for <see cref="MemoryAdmissionCacheDecorator{T}" /> over the accounting its local cache keeps.</summary>
[Immutable]
public sealed class AdmissionCacheDecoratorTests : DisposableServerUnitTestBase
{
    private const string CacheName = "orders";
    private const int ConcurrentRaceWidth = 64;
    private const string Self = "node-a";

    private readonly Meter _testMeter = new("test");

    /// <summary>Ensures RemoveAsync accounts for one removed local-owner entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentRemoveDeletesLocalKeyOnce(CancellationToken cancellationToken)
    {
        const string key = "remove-race";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, inner, accounting, _) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var entry = CreateEntry("v");

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), entry, cancellationToken)).IsTrue();
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);

        var remove = new ConcurrentCacheOp(cache, key, cancellationToken);
        var results = await RunSynchronizedConcurrentlyAsync(ConcurrentRaceWidth, remove.Remove, cancellationToken);

        var removedCount = 0;
        foreach (var result in results)
        {
            if (result)
                removedCount++;
        }

        _ = await Assert.That(removedCount).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(0);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(0);
        _ = await Assert.That(await KeyExistsAsync(inner, CacheName, key, cancellationToken)).IsFalse();
    }

    /// <summary>Ensures concurrent local-owner SetAsync misses account memory for one physical entry only.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentSetMissAccountsOneEntry(CancellationToken cancellationToken)
    {
        const string key = "set-race";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, inner, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var entry = CreateEntry("v");
        var expectedBytes = EstimateEntryBytes(estimator, CacheName, key, entry);

        var set = new ConcurrentCacheOp(cache, key, cancellationToken, entry);
        await RunSynchronizedConcurrentVoidAsync(ConcurrentRaceWidth, set.SetEntry, cancellationToken);

        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(expectedBytes);
        _ = await Assert.That(await KeyExistsAsync(inner, CacheName, key, cancellationToken)).IsTrue();
    }

    /// <summary>Ensures concurrent local-owner TryAddAsync misses account memory for one physical entry only.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentTryAddMissAddsSingleEntry(CancellationToken cancellationToken)
    {
        const string key = "try-add-race";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, inner, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var entry = CreateEntry("v");
        var expectedBytes = EstimateEntryBytes(estimator, CacheName, key, entry);

        var tryAdd = new ConcurrentCacheOp(cache, key, cancellationToken, entry);
        var results = await RunSynchronizedConcurrentlyAsync(ConcurrentRaceWidth, tryAdd.TryAddEntry, cancellationToken);

        var addedCount = 0;
        foreach (var added in results)
        {
            if (added)
                addedCount++;
        }

        _ = await Assert.That(addedCount).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(expectedBytes);
        _ = await Assert.That(await KeyExistsAsync(inner, CacheName, key, cancellationToken)).IsTrue();
    }

    /// <summary>Ensures concurrent local-owner UpdateAsync applies to replace accounting once for one physical entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentUpdateReplacesLocalKeyOnce(CancellationToken cancellationToken)
    {
        const string key = "update-race";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var initial = CreateEntry("a");
        const string updatedValue = "much-longer-value";
        var replacement = CreateEntry(updatedValue);

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), initial, cancellationToken)).IsTrue();
        var bytesBeforeUpdate = accounting.ReadEstimatedBytes();
        var expectedDelta = EstimateEntryBytes(estimator, CacheName, key, replacement) - EstimateEntryBytes(estimator, CacheName, key, initial);

        var update = new ConcurrentCacheOp(cache, key, cancellationToken, updatedValue: updatedValue);
        var results = await RunSynchronizedConcurrentlyAsync(ConcurrentRaceWidth, update.Update, cancellationToken);

        _ = await Assert.That(results).All(static result => result);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(bytesBeforeUpdate + expectedDelta);
    }

    /// <summary>Ensures RemoveExpirationAsync accounts for removed expiration metadata on a local-owner entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpiryAccountsShrinkForLocalKey(CancellationToken cancellationToken)
    {
        const string key = "remove-expiration-key";
        var timeProvider = new FakeTimeProvider();
        var physical = new NodeCache<string>(timeProvider, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var keyValue = new CacheKey(CacheName, key);
        var entry = new NodeCacheEntry<string>
        {
            Value = "v",
            Version = 1,
            ExpiresUtc = timeProvider.GetUtcNow().UtcDateTime.AddMinutes(10),
        };
        var expirationGrowth = EstimateExpirationMetadataDelta(estimator, keyValue, CreateEntry("v"));

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), entry, cancellationToken)).IsTrue();
        var bytesWithExpiration = accounting.ReadEstimatedBytes();

        _ = await Assert.That(await cache.RemoveExpirationAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), cancellationToken)).IsTrue();
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(bytesWithExpiration - expirationGrowth);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
    }

    /// <summary>Ensures two concurrent sets of one absent key with differently sized entries leave the total equal to the bytes of the stored entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentSetsLeaveStoredEntryBytes(CancellationToken cancellationToken)
    {
        const string key = "set-set-race";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var small = CreateEntry("a");
        var large = CreateEntry("a much longer value than the other writer stores");

        await RunSynchronizedConcurrentVoidAsync(
            2,
            index => cache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), index == 0 ? small : large, cancellationToken).AsTask(),
            cancellationToken);

        var stored = physical.GetEntry(new CacheKey(CacheName, key), cancellationToken);
        _ = await Assert.That(stored).IsNotNull();
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(EstimateEntryBytes(estimator, CacheName, key, stored!));
    }

    /// <summary>Ensures SetAsync replace accounts for value-size growth on a local-owner entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SetReplaceAccountsValueDeltaForLocalKey(CancellationToken cancellationToken)
    {
        const string key = "set-replace";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var initial = CreateEntry("a");
        var replacement = CreateEntry("much-longer-value");

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), initial, cancellationToken)).IsTrue();
        var bytesBeforeReplace = accounting.ReadEstimatedBytes();
        var expectedDelta = EstimateEntryBytes(estimator, CacheName, key, replacement) - EstimateEntryBytes(estimator, CacheName, key, initial);

        await cache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), replacement, cancellationToken);

        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(bytesBeforeReplace + expectedDelta);
    }

    /// <summary>Ensures TouchAsync accounts for added expiration metadata on a previously non-expiring entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TouchAccountsExpiryGrowthForLocalKey(CancellationToken cancellationToken)
    {
        const string key = "touch-key";
        var timeProvider = new FakeTimeProvider();
        var physical = new NodeCache<string>(timeProvider, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var keyValue = new CacheKey(CacheName, key);
        var entry = CreateEntry("v");
        var expirationGrowth = EstimateExpirationMetadataDelta(estimator, keyValue, entry);

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), entry, cancellationToken)).IsTrue();
        var bytesBeforeTouch = accounting.ReadEstimatedBytes();

        _ = await Assert.That(await cache.TouchAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), TimeSpan.FromMinutes(5), cancellationToken)).IsTrue();
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(bytesBeforeTouch + expirationGrowth);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
    }

    /// <summary>Ensures TouchAsync does not change accounting when expiration metadata was already present.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TouchChangesExpiryWhenMetadataPresent(CancellationToken cancellationToken)
    {
        const string key = "retouch-key";
        var timeProvider = new FakeTimeProvider();
        var physical = new NodeCache<string>(timeProvider, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, _) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var entry = new NodeCacheEntry<string>
        {
            Value = "v",
            Version = 1,
            ExpiresUtc = timeProvider.GetUtcNow().UtcDateTime.AddMinutes(10),
        };

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), entry, cancellationToken)).IsTrue();
        var bytesBeforeTouch = accounting.ReadEstimatedBytes();

        _ = await Assert.That(await cache.TouchAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), TimeSpan.FromMinutes(5), cancellationToken)).IsTrue();
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(bytesBeforeTouch);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
    }

    /// <summary>Ensures UpdateAsync accounts for value-size growth on a local-owner entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateAccountsValueDeltaForLocalKey(CancellationToken cancellationToken)
    {
        const string key = "update-replace";
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var (cache, _, accounting, estimator) = CreateLocalOwnerCache(Self, physical, _testMeter);
        var initial = CreateEntry("a");

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), initial, cancellationToken)).IsTrue();
        var bytesBeforeUpdate = accounting.ReadEstimatedBytes();
        const string updatedValue = "much-longer-value";
        var replacement = CreateEntry(updatedValue);
        var expectedDelta = EstimateEntryBytes(estimator, CacheName, key, replacement) - EstimateEntryBytes(estimator, CacheName, key, initial);

        _ = await Assert.That(await cache.UpdateAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, key), updatedValue, cancellationToken)).IsTrue();

        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
        _ = await Assert.That(accounting.ReadEstimatedBytes()).IsEqualTo(bytesBeforeUpdate + expectedDelta);
    }

    /// <inheritdoc />
    protected override void DisposeManaged() => _testMeter.Dispose();

    private static NodeCacheEntry<string> CreateEntry(string value) => new() { Value = value, Version = 1 };

    private static (MemoryAdmissionCacheDecorator<string> Cache, RequestCacheAdapter<string> Inner, MemoryUsageAccounting Accounting, CacheEntrySizeEstimator<string> Estimator)
        CreateLocalOwnerCache(string self, NodeCache<string> physical, Meter meter)
    {
        var inner = new RequestCacheAdapter<string>(physical);
        var accounting = new MemoryUsageAccounting(physical);
        var estimator = new CacheEntrySizeEstimator<string>();
        var gate = CreatePermissiveGate(accounting, self, meter);
        var cache = new MemoryAdmissionCacheDecorator<string>(inner, gate, estimator);
        return (cache, inner, accounting, estimator);
    }

    private static PressureGate CreatePermissiveGate(IMemoryUsageAccounting accounting, string nodeId, Meter meter)
    {
        var options = new PressureOptions
        {
            MaxEstimatedCacheBytes = 10_000_000_000,
            HighPressureThresholdPercent = 80,
            CriticalPressureThresholdPercent = 95,
        };
        return new PressureGate(new StateEvaluator(options), accounting, nodeId, meter);
    }

    private static long EstimateEntryBytes(CacheEntrySizeEstimator<string> estimator, string cacheName, string key, NodeCacheEntry<string> entry) =>
        estimator.EstimateBytes(new CacheKey(cacheName, key), entry, false);

    private static long EstimateExpirationMetadataDelta(CacheEntrySizeEstimator<string> estimator, CacheKey keyValue, NodeCacheEntry<string> entryWithoutExpiration)
    {
        var withoutExpiration = estimator.EstimateBytes(keyValue, entryWithoutExpiration, false);
        var withExpiration = estimator.EstimateBytes(
            keyValue,
            new NodeCacheEntry<string>(
                entryWithoutExpiration.Value,
                entryWithoutExpiration.Version,
                DateTime.UnixEpoch,
                entryWithoutExpiration.Expiration,
                entryWithoutExpiration.Tags),
            false);
        return withExpiration - withoutExpiration;
    }

    private static async Task<bool> KeyExistsAsync(RequestCacheAdapter<string> cache, string cacheName, string key, CancellationToken cancellationToken) =>
        (await cache.GetValueAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false)).Found;

    private static async Task RunSynchronizedConcurrentVoidAsync(int concurrency, Func<int, Task> operation, CancellationToken cancellationToken)
    {
        var runner = new SynchronizedConcurrentVoidRunner(operation, concurrency, cancellationToken);
        var tasks = new Task[concurrency];
        for (var i = 0; i < concurrency; i++)
            tasks[i] = runner.RunAfterGateAsync(i);

        await runner.Arrived.WaitAsync(cancellationToken).ConfigureAwait(false);
        runner.Release();
        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    private static async Task<T[]> RunSynchronizedConcurrentlyAsync<T>(int concurrency, Func<int, Task<T>> operation, CancellationToken cancellationToken)
    {
        var runner = new SynchronizedConcurrentRunner<T>(operation, concurrency, cancellationToken);
        var tasks = new Task<T>[concurrency];
        for (var i = 0; i < concurrency; i++)
            tasks[i] = runner.RunAfterGateAsync(i);

        await runner.Arrived.WaitAsync(cancellationToken).ConfigureAwait(false);
        runner.Release();
        return await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    [Immutable]
    private sealed class ConcurrentCacheOp
    {
        private readonly MemoryAdmissionCacheDecorator<string> _cache;
        private readonly CancellationToken _cancellationToken;
        private readonly NodeCacheEntry<string>? _entry;
        private readonly string _key;
        private readonly string? _updatedValue;

        internal ConcurrentCacheOp(
            MemoryAdmissionCacheDecorator<string> cache,
            string key,
            CancellationToken cancellationToken,
            NodeCacheEntry<string>? entry = null,
            string? updatedValue = null)
        {
            _cache = cache;
            _key = key;
            _cancellationToken = cancellationToken;
            _entry = entry;
            _updatedValue = updatedValue;
            Remove = RemoveCoreAsync;
            SetEntry = SetEntryCoreAsync;
            TryAddEntry = TryAddEntryCoreAsync;
            Update = UpdateCoreAsync;
        }

        internal Func<int, Task<bool>> Remove { get; }

        internal Func<int, Task> SetEntry { get; }

        internal Func<int, Task<bool>> TryAddEntry { get; }

        internal Func<int, Task<bool>> Update { get; }

        private Task<bool> RemoveCoreAsync(int index) => _cache.RemoveAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, _key), _cancellationToken).AsTask();

        private Task SetEntryCoreAsync(int index)
        {
            var entry = ThrowHelper.Required(_entry, "Entry is required for SetEntryAsync.");
            return _cache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, _key), entry, _cancellationToken).AsTask();
        }

        private Task<bool> TryAddEntryCoreAsync(int index)
        {
            var entry = ThrowHelper.Required(_entry, "Entry is required for TryAddEntryAsync.");
            return _cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, _key), entry, _cancellationToken).AsTask();
        }

        private Task<bool> UpdateCoreAsync(int index)
        {
            var updatedValue = ThrowHelper.Required(_updatedValue, "Updated value is required for UpdateAsync.");
            return _cache.UpdateAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, _key), updatedValue, _cancellationToken).AsTask();
        }
    }

    [Immutable]
    private sealed class SynchronizedConcurrentRunner<T>
    {
        private readonly TaskCompletionSource _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Func<int, Task<T>> _operation;
        private int _pendingArrivals;

        internal SynchronizedConcurrentRunner(Func<int, Task<T>> operation, int concurrency, CancellationToken cancellationToken)
        {
            _operation = operation;
            _pendingArrivals = concurrency;
            _cancellationToken = cancellationToken;
        }

        internal Task Arrived => _arrived.Task;

        internal void Release() => _ = _gate.TrySetResult();

        internal async Task<T> RunAfterGateAsync(int index)
        {
            if (Interlocked.Decrement(ref _pendingArrivals) == 0)
                _ = _arrived.TrySetResult();

            await _gate.Task.WaitAsync(_cancellationToken).ConfigureAwait(false);
            return await _operation(index).ConfigureAwait(false);
        }
    }

    [Immutable]
    private sealed class SynchronizedConcurrentVoidRunner
    {
        private readonly TaskCompletionSource _arrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Func<int, Task> _operation;
        private int _pendingArrivals;

        internal SynchronizedConcurrentVoidRunner(Func<int, Task> operation, int concurrency, CancellationToken cancellationToken)
        {
            _operation = operation;
            _pendingArrivals = concurrency;
            _cancellationToken = cancellationToken;
        }

        internal Task Arrived => _arrived.Task;

        internal void Release() => _ = _gate.TrySetResult();

        internal async Task RunAfterGateAsync(int index)
        {
            if (Interlocked.Decrement(ref _pendingArrivals) == 0)
                _ = _arrived.TrySetResult();

            await _gate.Task.WaitAsync(_cancellationToken).ConfigureAwait(false);
            await _operation(index).ConfigureAwait(false);
        }
    }
}
