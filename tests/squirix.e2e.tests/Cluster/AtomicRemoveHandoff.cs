using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.Server.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Checks a contested atomic deletion through live Native clients and seedless recovery.</summary>
internal sealed class AtomicRemoveHandoff
{
    private static readonly string Outside = RangeProcessKeys.Retained("outside-atomic");
    private readonly ICache<long> _cache;
    private readonly string[] _keys;

    private AtomicRemoveHandoff(ICache<long> cache, string[] keys)
    {
        _cache = cache;
        _keys = keys;
    }

    internal static async Task<AtomicRemoveHandoff> VerifyAsync(ISquirixClient writer, ISquirixClient reader, string moving, CancellationToken token)
    {
        var first = await writer.GetCacheAsync<long>("atomic-remove-handoff", token);
        var second = await reader.GetCacheAsync<long>("atomic-remove-handoff", token);
        // A suffix changes the full-key hash. Select the second key inside the same transferred child.
        string[] keys = [moving, RangeProcessKeys.Moving(moving + "-atomic")];
        await first.SetAsync(keys[0], 1, cancellationToken: token);
        await first.SetAsync(keys[1], 2, cancellationToken: token);
        await first.SetAsync(Outside, 3, cancellationToken: token);

        var rejection = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException, int>(
            new(first.RemoveManyAtomicAsync([keys[0], Outside], token)), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(rejection.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
        _ = await Assert.That((await first.GetValueAsync(keys[0], token)).Value).IsEqualTo(1L);
        _ = await Assert.That((await first.GetValueAsync(Outside, token)).Value).IsEqualTo(3L);

        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var left = CompeteAsync(first, [keys[0], keys[1], keys[0]], start.Task, token);
        var right = CompeteAsync(second, [keys[1], keys[0]], start.Task, token);
        _ = start.TrySetResult();
        var compete = await Task.WhenAll(left, right);
        Array.Sort(compete);
        _ = await Assert.That((compete[0], compete[1])).IsEqualTo((0, 2));

        var verified = new AtomicRemoveHandoff(first, keys);
        await verified.VerifyAbsentAsync(token);
        return verified;
    }

    internal async Task VerifyAbsentAsync(CancellationToken token)
    {
        _ = await Assert.That(await ReadAsync(_keys[0], token)).IsEqualTo(default);
        _ = await Assert.That(await ReadAsync(_keys[1], token)).IsEqualTo(default);
        _ = await Assert.That((await ReadAsync(Outside, token)).Value).IsEqualTo(3L);
    }

    private static async Task<int> CompeteAsync(ICache<long> cache, string[] keys, Task start, CancellationToken token)
    {
        await start.WaitAsync(token);
        return await cache.RemoveManyAtomicAsync(keys, token);
    }

    private Task<CacheValueResult<long>> ReadAsync(string key, CancellationToken token) =>
        Eventually.SucceedsAsync(
            (Cache: _cache, Key: key),
            static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
            TimeSpan.FromSeconds(20),
            [],
            token);
}
