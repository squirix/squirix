using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.App.Decorators;

/// <summary>
/// While a member of the replica group that owns a key reports critical memory pressure, admission refuses the writes that grow memory,
/// because every copy holds the same entries; removals, shrinking writes, and retried writes whose outcome is recorded pass.
/// </summary>
[Immutable]
public sealed class ReplicaPressureAdmissionTests : DisposableServerUnitTestBase
{
    private const string CacheName = "orders";
    private const string Key = "k";
    private const string RejectionsInstrument = "squirix_memory_rejections_total";
    private const string Self = "node-a";

    private static readonly NodeCacheEntry<string> Large = new() { Value = new string('x', 1000), Version = 1 };
    private static readonly NodeCacheEntry<string> Small = new() { Value = "s", Version = 2 };

    private readonly Meter _testMeter = new("replica-pressure-admission");

    /// <summary>A write that grows memory is refused with the replica pressure reason while the group has a pressured member, though this node has room.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task GrowingWriteRefusedOnMemberPressure(CancellationToken cancellationToken)
    {
        using var sink = new MeasurementSink(_testMeter);
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        var accounting = CreateAccounting();
        var cache = Create(inner.Object, accounting, static (_, _) => true, null);

        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(
            cache.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Large, cancellationToken).AsTask(),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(sink.HasEvent(RejectionsInstrument, ("reason", PressureGate.ReplicaPressureReason), ("operation", AdmissionOperations.Set))).IsTrue();
        _ = await Assert.That(accounting.ReadRejectedWriteCount()).IsEqualTo(1L);
    }

    /// <summary>The group lookup is asked with the cache and the key of the write, so it reaches the group that owns the key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task MemberLookupUsesKeyGroup(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(
            Arg.Is<CacheKey>(static cacheKey => string.Equals(cacheKey.Namespace, CacheName, StringComparison.Ordinal)),
            Arg.Any<CancellationToken>(),
            Arg.Any<ICacheRequestContext?>()).ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        _ = inner.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Arg.Any<NodeCacheEntry<string>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.CompletedTask);
        var cache = Create(
            inner.Object,
            CreateAccounting(),
            static (cacheName, key) => string.Equals(cacheName, CacheName, StringComparison.Ordinal) && string.Equals(key, "pressured", StringComparison.Ordinal),
            null);

        await cache.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Large, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(
            cache.SetEntryAsync("op-1", new CacheKey(CacheName, "pressured"), Large, cancellationToken).AsTask(),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>When this node itself refuses the write, its own reason is reported, not the replica one.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OwnPressureTakesPrecedence(CancellationToken cancellationToken)
    {
        using var sink = new MeasurementSink(_testMeter);
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        var cache = Create(inner.Object, CreateAccounting(), static (_, _) => true, null, 1);

        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(
            cache.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Large, cancellationToken).AsTask(),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(sink.HasEvent(RejectionsInstrument, ("reason", PressureGate.EstimatedLimitReason))).IsTrue();
        _ = await Assert.That(sink.HasEvent(RejectionsInstrument, ("reason", PressureGate.ReplicaPressureReason))).IsFalse();
    }

    /// <summary>A retried write whose outcome is recorded is replayed while a member is pressured, never refused, and counts no rejection.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecordedWriteReplaysWhileMemberPressured(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        _ = inner.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Arg.Any<NodeCacheEntry<string>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.CompletedTask);
        var accounting = CreateAccounting();
        var cache = Create(inner.Object, accounting, static (_, _) => true, static (_, _, operationId) => string.Equals(operationId, "op-1", StringComparison.Ordinal));

        await cache.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Large, cancellationToken);

        _ = await Assert.That(accounting.ReadRejectedWriteCount()).IsEqualTo(0L);
    }

    /// <summary>A removal passes while a member is pressured: it frees memory on every copy.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveIsAdmittedWhileMemberPressured(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.RemoveAsync("op-1", new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>()).ReturnsAsync(ValueTask.FromResult(true));
        var cache = Create(inner.Object, CreateAccounting(), static (_, _) => true, null);

        var removed = await cache.RemoveAsync("op-1", new CacheKey(CacheName, Key), cancellationToken);

        _ = await Assert.That(removed).IsTrue();
    }

    /// <summary>A write that shrinks the entry passes while a member is pressured.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ShrinkingWriteAdmittedOnMemberPressure(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(Large));
        _ = inner.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Arg.Any<NodeCacheEntry<string>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.CompletedTask);
        var accounting = CreateAccounting();
        var cache = Create(inner.Object, accounting, static (_, _) => true, null);

        await cache.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Small, cancellationToken);

        _ = await Assert.That(accounting.ReadRejectedWriteCount()).IsEqualTo(0L);
    }

    /// <summary>A write passes while no member reports pressure, and a host that replicates nothing has no lookup.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WriteWithoutMemberPressurePasses(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        _ = inner.SetEntryAsync("op-1", new CacheKey(CacheName, Key), Arg.Any<NodeCacheEntry<string>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.CompletedTask);
        var instance = inner.Object;
        var accounting = CreateAccounting();

        await Create(instance, accounting, static (_, _) => false, null).SetEntryAsync("op-1", new CacheKey(CacheName, Key), Large, cancellationToken);
        await Create(instance, accounting, null, null).SetEntryAsync("op-1", new CacheKey(CacheName, Key), Large, cancellationToken);

        _ = await Assert.That(accounting.ReadRejectedWriteCount()).IsEqualTo(0L);
    }

    private static MemoryUsageAccounting CreateAccounting() => new(TestCache.Create<string>(TimeProvider.System));

    private MemoryAdmissionCacheDecorator<string> Create(
        IRequestCache<string> inner,
        MemoryUsageAccounting accounting,
        Func<string, string, bool>? hasMemberPressure,
        Func<string, string, string, bool>? hasRecordedOutcome,
        long maxEstimatedCacheBytes = 10_000_000_000)
    {
        var options = new PressureOptions { MaxEstimatedCacheBytes = maxEstimatedCacheBytes, HighPressureThresholdPercent = 80, CriticalPressureThresholdPercent = 95 };
        var gate = new PressureGate(new StateEvaluator(options), accounting, Self, _testMeter);
        return new MemoryAdmissionCacheDecorator<string>(inner, gate, new AdmissionSizeEstimator<string>(), hasRecordedOutcome, null, null, hasMemberPressure);
    }
}
