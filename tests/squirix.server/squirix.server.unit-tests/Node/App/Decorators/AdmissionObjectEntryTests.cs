using System;
using System.Diagnostics.Metrics;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App.Decorators;

/// <summary>Admission tests for object cache entries with complex payloads.</summary>
[Immutable]
public sealed class AdmissionObjectEntryTests : DisposableServerUnitTestBase
{
    private const string CacheName = "orders";
    private const string Self = "node-a";

    private readonly Meter _testMeter = new("test");

    /// <summary>Large object entries are rejected once the projected usage exceeds the configured limit.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OversizedObjectUsageRejectedPastLimit(CancellationToken cancellationToken)
    {
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var physical = TestCache.CreateStoredValue(TimeProvider.System);
        var accounting = new MemoryUsageAccounting(physical);
        var options = new PressureOptions
        {
            MaxEstimatedCacheBytes = 400_000,
            HighPressureThresholdPercent = 80,
            CriticalPressureThresholdPercent = 95,
        };
        var gate = new PressureGate(new StateEvaluator(options), accounting, Self, _testMeter);
        var inner = new RequestCacheAdapter<StoredValue>(physical);
        var cache = new MemoryAdmissionCacheDecorator<StoredValue>(inner, gate, estimator);
        var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromJson(Encoding.UTF8.GetBytes($$"""{"Data":"{{new string('y', 250_000)}}"}""")), Version = 1 };

        _ = await Assert.That(await cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, "a"), entry, cancellationToken)).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException, bool>(
            cache.TryAddEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, "b"), entry, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(accounting.ReadEntryCount()).IsEqualTo(1);
    }

    /// <summary>Removing a deadline cannot grow memory and needs no admission read, even under critical pressure.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpirationSkipsRead(CancellationToken cancellationToken)
    {
        var estimator = new AdmissionSizeEstimator<StoredValue>();
        var physical = TestCache.CreateStoredValue(TimeProvider.System);
        var inner = new RequestCacheAdapter<StoredValue>(physical);
        await inner.SetEntryAsync(
            UnitMutationOpIds.Default,
            new CacheKey(CacheName, "a"),
            new NodeCacheEntry<StoredValue>(StoredValue.FromText("value"), 1, DateTime.UtcNow.AddHours(1)),
            cancellationToken);
        var options = new PressureOptions { MaxEstimatedCacheBytes = 1, HighPressureThresholdPercent = 80, CriticalPressureThresholdPercent = 95 };
        var gate = new PressureGate(new StateEvaluator(options), new MemoryUsageAccounting(physical), Self, _testMeter);
        var cache = new MemoryAdmissionCacheDecorator<StoredValue>(
            inner,
            gate,
            estimator,
            readStored: static (_, _, _) => throw new InvalidOperationException("Admission must not read the entry."),
            hasMemberPressure: static (_, _) => true);

        _ = await Assert.That(await cache.RemoveExpirationAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, "a"), cancellationToken)).IsTrue();
        var stored = await inner.GetEntryAsync(new CacheKey(CacheName, "a"), cancellationToken);
        _ = await Assert.That(stored!.ExpiresUtc).IsNull();
    }

    /// <inheritdoc />
    protected override void DisposeManaged() => _testMeter.Dispose();
}
