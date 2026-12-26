using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.App.Decorators;

/// <summary>
/// The fenced read of memory admission runs only where admission would refuse a conditional write, and the outcome the fence itself
/// recorded for the retried write is replayed after it.
/// </summary>
[Immutable]
public sealed class AdmissionFencedReadTests : DisposableServerUnitTestBase
{
    private const string CacheName = "orders";
    private const string Key = "k";
    private const string OperationId = "op-1";

    private static readonly NodeCacheEntry<string> Stored = new() { Value = "s", Version = 2 };

    private readonly Meter _testMeter = new("test");

    /// <summary>An update whose fenced read finds the key absent, with no outcome recorded, answers false without calling the inner pipeline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AbsentUpdateAnswersFalse(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        var cache = Create(inner.Object, static (_, _, _) => false, static (_, _, _) => ValueTask.FromResult(default(NodeCacheEntryPeek<string>)));

        // The inner double has no update set up: a call would throw.
        var updated = await cache.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", cancellationToken);

        _ = await Assert.That(updated).IsFalse();
    }

    /// <summary>An add of an absent key is admitted and written without a fenced read.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AdmittedAddSkipsFence(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        _ = inner.TryAddEntryAsync(OperationId, new CacheKey(CacheName, Key), Arg.Any<NodeCacheEntry<string>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult(true));
        var cache = Create(inner.Object, static (_, _, _) => false, static (_, _, _) => throw new InvalidOperationException("The fence must not run."));

        var added = await cache.TryAddEntryAsync(OperationId, new CacheKey(CacheName, Key), Stored, cancellationToken);

        _ = await Assert.That(added).IsTrue();
    }

    /// <summary>An update of a present key is admitted and written without a fenced read.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AdmittedUpdateSkipsFence(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(Stored));
        _ = inner.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult(true));
        var cache = Create(inner.Object, static (_, _, _) => false, static (_, _, _) => throw new InvalidOperationException("The fence must not run."));

        var updated = await cache.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", cancellationToken);

        _ = await Assert.That(updated).IsTrue();
    }

    /// <summary>A fenced read that confirms the refusal, with no outcome recorded, answers false without calling the inner pipeline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConfirmedRefusalAnswersFalse(CancellationToken cancellationToken)
    {
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(Stored));
        var cache = Create(inner.Object, static (_, _, _) => false, static (_, _, _) => ValueTask.FromResult(new NodeCacheEntryPeek<string>(Stored, false)));

        // The inner double has no add set up: a call would throw.
        var added = await cache.TryAddEntryAsync(OperationId, new CacheKey(CacheName, Key), Stored, cancellationToken);

        _ = await Assert.That(added).IsFalse();
    }

    /// <summary>An add refused by the fenced read replays the outcome the fence recorded for the same operation instead of answering false.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OutcomeRecordedByFenceReplaysAdd(CancellationToken cancellationToken)
    {
        var recorded = false;
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(Stored));
        _ = inner.TryAddEntryAsync(OperationId, new CacheKey(CacheName, Key), Arg.Any<NodeCacheEntry<string>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult(true));
        var cache = Create(
            inner.Object,
            (_, _, _) => Volatile.Read(ref recorded),
            (_, _, _) =>
            {
                Volatile.Write(ref recorded, true);
                return ValueTask.FromResult(new NodeCacheEntryPeek<string>(Stored, false));
            });

        var added = await cache.TryAddEntryAsync(OperationId, new CacheKey(CacheName, Key), Stored, cancellationToken);

        _ = await Assert.That(added).IsTrue();
    }

    /// <summary>An update refused by the fenced read replays the outcome the fence recorded for the same operation instead of answering false.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OutcomeRecordedByFenceReplaysUpdate(CancellationToken cancellationToken)
    {
        var recorded = false;
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        _ = inner.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult(true));
        var cache = Create(
            inner.Object,
            (_, _, _) => Volatile.Read(ref recorded),
            (_, _, _) =>
            {
                Volatile.Write(ref recorded, true);
                return ValueTask.FromResult(default(NodeCacheEntryPeek<string>));
            });

        var updated = await cache.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", cancellationToken);

        _ = await Assert.That(updated).IsTrue();
    }

    /// <summary>An update whose fenced read finds an entry past its deadline goes to the inner pipeline, which commits the expiry before it answers.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PendingExpiryHandsUpdateToInner(CancellationToken cancellationToken)
    {
        var reached = false;
        var inner = IRequestCache<string>.Mock(MockBehavior.Strict);
        _ = inner.GetEntryAsync(new CacheKey(CacheName, Key), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(ValueTask.FromResult<NodeCacheEntry<string>?>(null));
        _ = inner.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>()).ReturnsAsync((_, _, _, _, _) =>
        {
            Volatile.Write(ref reached, true);
            return ValueTask.FromResult(false);
        });
        var cache = Create(inner.Object, static (_, _, _) => false, static (_, _, _) => ValueTask.FromResult(new NodeCacheEntryPeek<string>(Stored, true)));

        var updated = await cache.UpdateAsync(OperationId, new CacheKey(CacheName, Key), "v2", cancellationToken);

        _ = await Assert.That(updated).IsFalse();
        _ = await Assert.That(Volatile.Read(ref reached)).IsTrue();
    }

    /// <inheritdoc />
    protected override void DisposeManaged() => _testMeter.Dispose();

    private MemoryAdmissionCacheDecorator<string> Create(
        IRequestCache<string> inner,
        Func<string, string, string, bool> hasRecordedOutcome,
        Func<string, string, CancellationToken, ValueTask<NodeCacheEntryPeek<string>>> readFenced)
    {
        var accounting = new MemoryUsageAccounting(TestCache.Create<string>(TimeProvider.System));
        var options = new PressureOptions { MaxEstimatedCacheBytes = 10_000_000_000, HighPressureThresholdPercent = 80, CriticalPressureThresholdPercent = 95 };
        var gate = new PressureGate(new StateEvaluator(options), accounting, "node-a", _testMeter);
        return new MemoryAdmissionCacheDecorator<string>(inner, gate, new AdmissionSizeEstimator<string>(), hasRecordedOutcome, null, readFenced);
    }
}
