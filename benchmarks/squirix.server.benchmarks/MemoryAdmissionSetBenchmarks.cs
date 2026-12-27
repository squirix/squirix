using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>Cost of a Set through memory admission over a stored-entry read that holds an entry, without pressure.</summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 2, iterationCount: 5)]
public class MemoryAdmissionSetBenchmarks
{
    private const string CacheName = "cache";
    private const string Key = "key";
    private const string NodeId = "n1";
    private const int OperationsPerInvoke = 100_000;
    private static readonly StoredValue ResidentText = StoredValue.FromText("stored");
    private static readonly StoredValue ValueText = StoredValue.FromText("value");
    private MemoryAdmissionCacheDecorator<StoredValue>? _admission;
    private Meter? _meter;

    /// <summary>Releases the meter created during setup.</summary>
    [GlobalCleanup]
    public void Cleanup() => _meter?.Dispose();

    /// <summary>Runs Sets that replace a stored entry.</summary>
    /// <returns>A task that completes when all operations finish.</returns>
    [Benchmark(OperationsPerInvoke = OperationsPerInvoke)]
    public async Task SetAsync()
    {
        var admission = ThrowHelper.Required(_admission, "Benchmark decorator was not initialized.");
        var entry = new NodeCacheEntry<StoredValue>(ValueText);
        for (var i = 0; i < OperationsPerInvoke; i++)
            await admission.SetEntryAsync("op", new CacheKey(CacheName, Key), entry, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>Creates the admission decorator over an inner cache that completes synchronously.</summary>
    [GlobalSetup]
    public void Setup()
    {
        _meter = new Meter("Squirix.Benchmarks.AdmissionSet");
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var accounting = new MemoryUsageAccounting(BenchmarkCache.CreateStoredValue(TimeProvider.System));
        var options = new PressureOptions { MaxEstimatedCacheBytes = 10_000_000_000, HighPressureThresholdPercent = 80, CriticalPressureThresholdPercent = 95 };
        var gate = new PressureGate(new StateEvaluator(options), accounting, NodeId, _meter);
        _admission = new MemoryAdmissionCacheDecorator<StoredValue>(new StoredCache(), gate, estimator);
    }

    /// <summary>Inner cache that holds one entry and completes every call at once.</summary>
    [Immutable]
    private sealed class StoredCache : IRequestCache<StoredValue>
    {
        private readonly NodeCacheEntry<StoredValue> _stored = new(ResidentText);

        public ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            ValueTask.FromResult<NodeCacheEntry<StoredValue>?>(_stored);

        public ValueTask<NodeCacheValueResult<StoredValue>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            throw new NotSupportedException();

        public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            throw new NotSupportedException();

        public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            throw new NotSupportedException();

        public ValueTask SetEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            ICacheRequestContext? request = null) => ValueTask.CompletedTask;

        public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            throw new NotSupportedException();

        public ValueTask<bool> TryAddEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            ICacheRequestContext? request = null) => throw new NotSupportedException();

        public ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, StoredValue value, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
            throw new NotSupportedException();
    }
}
