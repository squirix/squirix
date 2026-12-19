using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Server.Utils;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Unit tests covering expiration operations: TouchAsync and RemoveExpirationAsync.</summary>
[Immutable]
public sealed class ExpirationOperationsTests : ServerUnitTestBase
{
    /// <summary>Verifies concurrent TouchAsync calls from separate workers on a live key all succeed with no spurious failure under contention.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentTouchOnLiveKeyAlwaysSucceeds(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        var key = SlotKey.Default("touch-race");
        cache.Set(key, new SlotEntry<string> { Value = "v", Expiration = TimeSpan.FromHours(1), Version = 1 }, cancellationToken);

        const int width = 32;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = new Task<bool>[width];
        for (var i = 0; i < width; i++)
        {
            var state = new TouchRaceState(cache, key, gate.Task, cancellationToken);
            tasks[i] = Task.Factory.StartNew(RunTouchAfterGateAsync, state, cancellationToken, TaskCreationOptions.None, TaskScheduler.Default).Unwrap();
        }

        _ = gate.TrySetResult();
        var results = await Task.WhenAll(tasks);
        _ = await Assert.That(results).All(static result => result);
    }

    /// <summary>A same-key expiry mutation observes the replacement and preserves its value and version.</summary>
    /// <param name="persist">Whether to remove the deadline instead of extending it.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SetAndExpiryMutationKeepOneRevision(bool persist, CancellationToken cancellationToken)
    {
        using var payloads = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var store = payloads.BackingStore!;
        var clock = new FakeTimeProvider();
        var now = clock.GetUtcNow().UtcDateTime;
        var cache = new NodeCache<SlotValue>(clock, null, payloads: payloads);
        var key = SlotKey.Default("same-key");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromInteger(10)), cancellationToken);

        using var releaseWrite = new ManualResetEventSlim();
        var writeLocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var mutationStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.ResidentWriteLocked = _ =>
        {
            if (writeLocked.TrySetResult())
                releaseWrite.Wait(cancellationToken);
        };

        var next = new SlotEntry<SlotValue>(SlotValue.FromInteger(20), 2, now.AddMinutes(1));
        var write = Task.Factory.StartNew(() => cache.Set(key, next, cancellationToken), cancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Task<bool>? mutate = null;
        var applied = false;
        var extension = TimeSpan.FromMinutes(2);
        try
        {
            await writeLocked.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
            mutate = Task.Factory.StartNew(
                () =>
                {
                    _ = mutationStarted.TrySetResult();
                    return persist ? cache.RemoveExpiration(key, cancellationToken) : cache.Touch(key, extension, cancellationToken);
                },
                cancellationToken,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default);
            await mutationStarted.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        }
        finally
        {
            store.ResidentWriteLocked = null;
            releaseWrite.Set();
            await write;
            if (mutate != null)
                applied = await mutate;
        }

        _ = await Assert.That(applied).IsTrue();
        var entry = cache.GetEntry(key, cancellationToken);
        _ = await Assert.That(entry?.Value.Integer).IsEqualTo(20L);
        _ = await Assert.That(entry?.Version).IsEqualTo(2L);
        _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(persist ? null : now.Add(extension));
        clock.Advance(extension);
        _ = await Assert.That(cache.GetValue(key, cancellationToken).Found).IsEqualTo(persist);
    }

    /// <summary>Verifies RemoveExpirationAsync removes expiration for an existing expiring key and the value remains after the old expiration window.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpiryClearsOnlyTheExpiryAsync(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch.AddDays(1));
        var cache = new NodeCache<string>(clock, new EntrySizeEstimator<string>());
        cache.Set(SlotKey.Default("k1"), new SlotEntry<string> { Value = "v", ExpiresUtc = clock.GetUtcNow().UtcDateTime.AddMilliseconds(150), Version = 1 }, cancellationToken);

        var entryBefore = cache.GetEntry(SlotKey.Default("k1"), cancellationToken);
        _ = await Assert.That(entryBefore).IsNotNull();
        _ = await Assert.That(entryBefore.ExpiresUtc).IsNotNull();

        var ok = cache.RemoveExpiration(SlotKey.Default("k1"), cancellationToken);
        _ = await Assert.That(ok).IsTrue();

        var entryAfter = cache.GetEntry(SlotKey.Default("k1"), cancellationToken);
        _ = await Assert.That(entryAfter).IsNotNull();
        _ = await Assert.That(entryAfter.ExpiresUtc).IsNull();
        clock.Advance(TimeSpan.FromMilliseconds(200));
        var found = cache.GetValue(SlotKey.Default("k1"), cancellationToken);
        _ = await Assert.That(found.Found).IsTrue();
        _ = await Assert.That(found.Value).IsEqualTo("v");
    }

    /// <summary>Verifies RemoveExpirationAsync on a non-expiring key returns false and leaves the value and absence of expiration unchanged.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpiryNonExpiringFalseKeepsLive(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        cache.Set(SlotKey.Default("k"), new SlotEntry<string> { Value = "v", Version = 1 }, cancellationToken);

        _ = await Assert.That(cache.RemoveExpiration(SlotKey.Default("k"), cancellationToken)).IsFalse();
        var entry = cache.GetEntry(SlotKey.Default("k"), cancellationToken);
        _ = await Assert.That(entry).IsNotNull();
        _ = await Assert.That(entry.Value).IsEqualTo("v");
        _ = await Assert.That(entry.ExpiresUtc).IsNull();
    }

    /// <summary>Verifies RemoveExpirationAsync returns false for a missing key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpiryReturnsFalseForMissingKey(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<int>(TimeProvider.System, new EntrySizeEstimator<int>());
        _ = await Assert.That(cache.RemoveExpiration(SlotKey.Default("missing"), cancellationToken)).IsFalse();
    }

    /// <summary>Verifies RemoveExpirationAsync removes expiration once and returns false when the key is already persistent.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpiryReturnsFalseForPersistent(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new EntrySizeEstimator<string>());
        cache.Set(
            SlotKey.Default("k"),
            new SlotEntry<string>
            {
                Value = "v",
                Expiration = TimeSpan.FromMinutes(1),
            },
            cancellationToken);

        _ = await Assert.That(cache.RemoveExpiration(SlotKey.Default("k"), cancellationToken)).IsTrue();
        _ = await Assert.That(cache.RemoveExpiration(SlotKey.Default("k"), cancellationToken)).IsFalse();
        var entry = cache.GetEntry(SlotKey.Default("k"), cancellationToken);
        _ = await Assert.That(entry).IsNotNull();
        _ = await Assert.That(entry.Value).IsEqualTo("v");
        _ = await Assert.That(entry.ExpiresUtc).IsNull();
    }

    /// <summary>Verifies RemoveExpirationAsync does not resurrect an already expired entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpiryWontResurrectExpiredEntry(CancellationToken cancellationToken)
    {
        var timeProvider = new FakeTimeProvider();
        var cache = new NodeCache<string>(timeProvider, new EntrySizeEstimator<string>());

        cache.Set(
            SlotKey.Default("k"),
            new SlotEntry<string>
            {
                Value = "v",
                Expiration = TimeSpan.FromMilliseconds(10),
            },
            cancellationToken);

        timeProvider.Advance(TimeSpan.FromMilliseconds(30));

        _ = await Assert.That(cache.RemoveExpiration(SlotKey.Default("k"), cancellationToken)).IsFalse();
        var result = cache.GetValue(SlotKey.Default("k"), cancellationToken);
        _ = await Assert.That(result.Found).IsFalse();
    }

    private static async Task<bool> RunTouchAfterGateAsync(object? state)
    {
        var race = state as TouchRaceState ?? ThrowHelper.Throw<TouchRaceState>(new InvalidOperationException());
        await race.Gate.WaitAsync(race.CancellationToken).ConfigureAwait(false);
        return race.Cache.Touch(race.Key, TimeSpan.FromMinutes(5), race.CancellationToken);
    }

    [Immutable]
    private sealed class TouchRaceState
    {
        internal TouchRaceState(NodeCache<string> cache, SlotKey key, Task gate, CancellationToken cancellationToken)
        {
            Cache = cache;
            Key = key;
            Gate = gate;
            CancellationToken = cancellationToken;
        }

        internal NodeCache<string> Cache { get; }

        internal CancellationToken CancellationToken { get; }

        internal Task Gate { get; }

        internal SlotKey Key { get; }
    }
}
