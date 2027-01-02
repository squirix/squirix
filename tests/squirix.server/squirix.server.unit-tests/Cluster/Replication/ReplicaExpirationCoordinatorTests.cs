using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>How the expiry batch runner reacts to a delegate that throws, to a bad key, and to a key already in flight.</summary>
public sealed class ReplicaExpirationCoordinatorTests : ServerUnitTestBase
{
    private const string CacheName = "default";

    /// <summary>Disposal gives queued keys independent exceptions and lets the active batch finish.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DisposalIsolatesQueuedFailures(CancellationToken token)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var coordinator = new ReplicaExpirationCoordinator<string>(async _ =>
        {
            entered.SetResult();
            await release.Task.ConfigureAwait(false);
            return [("live", null)];
        })
        { ShutdownTimeProvider = TimeProvider.System };

        var running = coordinator.ExpireAsync(CacheName, "active", token);
        await entered.Task.WaitAsync(token);
        var queued = coordinator.ExpireMany([(CacheName, "a"), (CacheName, "b")], token);
        var disposal = coordinator.DisposeAsync().AsTask();
        try
        {
            var first = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(queued[0], TimeSpan.FromSeconds(10), TimeProvider.System, token);
            var second = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(queued[1], TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(first).IsNotSameReferenceAs(second);
            _ = await Assert.That(first.ObjectName).IsEqualTo(nameof(ReplicaExpirationCoordinator<>));
            _ = await Assert.That(second.ObjectName).IsEqualTo(first.ObjectName);
            _ = await Assert.That(disposal.IsCompleted).IsFalse();
        }
        finally
        {
            release.SetResult();
        }

        await disposal.WaitAsync(token);
        _ = await Assert.That(await running).IsEqualTo("live");
    }

    /// <summary>Shared tombstone failures preserve the cause across intervening live keys and unrelated errors.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task MixedResultsKeepOriginalFailures(CancellationToken token)
    {
        var shared = new InvalidOperationException("commit");
        var other = new InvalidOperationException("commit");
        await using var coordinator = new ReplicaExpirationCoordinator<string>(_ =>
            Task.FromResult<(string? Entry, Exception? Failure)[]>([(null, shared), ("live", null), (null, other), (null, shared)]))
        { ShutdownTimeProvider = TimeProvider.System };
        var waits = coordinator.ExpireMany([(CacheName, "a"), (CacheName, "b"), (CacheName, "c"), (CacheName, "d")], token);

        _ = await Assert.That(await waits[1]).IsEqualTo("live");
        foreach (var index in new[] { 0, 2, 3 })
        {
            var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(waits[index], TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(error).IsSameReferenceAs(index == 2 ? other : shared);
        }
    }

    /// <summary>A bad key of a group of keys is refused before any of them is queued, so no key waits in the queue without a runner.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BadKeyQueuesNoneOfTheGroup(CancellationToken cancellationToken)
    {
        var seen = new ConcurrentQueue<string>();
        await using var expiration = new ReplicaExpirationCoordinator<string>(keys =>
        {
            foreach (var (_, key) in keys)
                seen.Enqueue(key);

            return Task.FromResult(new (string? Entry, Exception? Failure)[keys.Count]);
        })
        { ShutdownTimeProvider = TimeProvider.System };

        var error = NodeExceptionAssert.For<ArgumentException>().Throws(
            expiration,
            static refused => _ = refused.ExpireMany([(CacheName, "key-a"), (CacheName, string.Empty)], CancellationToken.None));
        _ = await expiration.ExpireAsync(CacheName, "key-b", cancellationToken);

        _ = await Assert.That(error).IsNotNull();
        await SequenceAssert.EqualAsync(["key-b"], seen.ToArray(), StringComparer.Ordinal);
    }

    /// <summary>A caller of a key whose batch is in flight joins that batch: the delegate sees the key once and both callers get its result.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CallerOfInFlightKeyJoinsItsBatch(CancellationToken cancellationToken)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sizes = new ConcurrentQueue<int>();
        await using var expiration = new ReplicaExpirationCoordinator<string>(async keys =>
        {
            sizes.Enqueue(keys.Count);
            _ = entered.TrySetResult();
            await release.Task.ConfigureAwait(false);
            return [("live", null)];
        })
        { ShutdownTimeProvider = TimeProvider.System };

        var first = expiration.ExpireAsync(CacheName, "key-a", cancellationToken);
        await entered.Task.WaitAsync(cancellationToken);
        var second = expiration.ExpireAsync(CacheName, "key-a", cancellationToken);
        release.SetResult();

        _ = await Assert.That((await first, await second)).IsEqualTo(("live", "live"));
        await SequenceAssert.EqualAsync([1], sizes.ToArray());
    }

    /// <summary>
    /// A delegate that throws before it returns a task fails the keys of its batch and the keys queued behind it, and the next expiry starts a
    /// new runner instead of waiting for one that ended.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SyncThrowRefusesBatchAndRecovers(CancellationToken cancellationToken)
    {
        var calls = 0;
        var refusal = new InvalidOperationException("refused synchronously");
        await using var expiration = new ReplicaExpirationCoordinator<string>(keys => Interlocked.Increment(ref calls) == 1
                ? throw refusal
                : Task.FromResult(new (string? Entry, Exception? Failure)[keys.Count]))
        { ShutdownTimeProvider = TimeProvider.System, MaxBatchKeys = 1 };

        var waits = expiration.ExpireMany([(CacheName, "key-a"), (CacheName, "key-b")], cancellationToken);

        var active = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(waits[0], TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        var queued = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(waits[1], TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(active).IsSameReferenceAs(refusal);
        _ = await Assert.That(queued).IsSameReferenceAs(refusal);
        var later = await expiration.ExpireAsync(CacheName, "key-c", cancellationToken);

        _ = await Assert.That(later).IsNull();
        _ = await Assert.That(Volatile.Read(ref calls)).IsEqualTo(2);
    }
}
