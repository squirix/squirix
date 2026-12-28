extern alias Sdk;

using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Sdk::Squirix.Transport;
using Squirix.RegisterTestKit;
using Squirix.Server.TestKit;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Checks a contested atomic deletion through live Native clients and seedless recovery.</summary>
internal sealed class AtomicRemoveHandoff
{
    private static readonly string Outside = RangeProcessKeys.Retained("outside-atomic");
    private readonly CacheSdk.ICache<long> _cache;
    private readonly AtomicRemoveHistory _history = new();
    private readonly string[] _keys;

    private AtomicRemoveHandoff(CacheSdk.ICache<long> cache, string[] keys)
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

        var verified = new AtomicRemoveHandoff(first, keys);
        var rejected = verified._history.Begin();
        var rejection = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException, int>(
            new ValueTask<int>(first.RemoveManyAtomicAsync([keys[0], Outside], token)),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            token);
        _ = await Assert.That(rejection.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
        verified._history.End(rejected, AtomicRemoveHistory.Action.Rejected, 0);
        _ = await Assert.That((await first.GetValueAsync(keys[0], token)).Value).IsEqualTo(1L);
        _ = await Assert.That((await first.GetValueAsync(Outside, token)).Value).IsEqualTo(3L);

        var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var left = verified.CompeteAsync(first, [keys[0], keys[1], keys[0]], start.Task, token);
        var right = verified.CompeteAsync(second, [keys[1], keys[0]], start.Task, token);
        var firstRead = verified.ObserveAsync(0, start.Task, token);
        var secondRead = verified.ObserveAsync(1, start.Task, token);
        _ = start.TrySetResult();
        await Task.WhenAll(left, right, firstRead, secondRead);
        int[] compete = [await left, await right];
        Array.Sort(compete);
        _ = await Assert.That((compete[0], compete[1])).IsEqualTo((0, 2));

        await verified.VerifyAbsentAsync(token);
        return verified;
    }

    internal int BeginRecovery() => _history.Begin();

    internal async Task SaveWitnessAsync(string prefix, int recovery, CancellationToken token)
    {
        var events = _history.Snapshot();
        var order = AtomicRemoveHistory.Witness(events);
        var report = new HistoryJsonContext.AtomicWitness(_keys, [_keys[0], Outside], recovery, events, order, order != null);
        await File.WriteAllTextAsync(prefix + ".atomic.json", JsonSerializer.Serialize(report, HistoryJsonContext.Default.AtomicWitnessInfo), token);
        _ = await Assert.That(order).IsNotNull();
    }

    internal async Task VerifyAbsentAsync(CancellationToken token)
    {
        _ = await Assert.That(await ObserveAsync(0, Task.CompletedTask, token)).IsEqualTo(default);
        _ = await Assert.That(await ObserveAsync(1, Task.CompletedTask, token)).IsEqualTo(default);
        _ = await Assert.That((await ReadAsync(Outside, token)).Value).IsEqualTo(3L);
    }

    private async Task<int> CompeteAsync(CacheSdk.ICache<long> cache, string[] keys, Task start, CancellationToken token)
    {
        await start.WaitAsync(token);
        var invoked = _history.Begin();
        var removed = await cache.RemoveManyAtomicAsync(keys, token);
        _history.End(invoked, AtomicRemoveHistory.Action.Remove, removed);
        return removed;
    }

    private async Task<CacheSdk.CacheValueResult<long>> ObserveAsync(int index, Task start, CancellationToken token)
    {
        await start.WaitAsync(token);
        var invoked = _history.Begin();
        var value = await ReadAsync(_keys[index], token);
        var kind = index == 0 ? AtomicRemoveHistory.Action.ReadFirst : AtomicRemoveHistory.Action.ReadSecond;
        _history.End(invoked, kind, value.Found ? int.CreateChecked(value.Value) : 0);
        if (value.Found)
            _ = await Assert.That(value.Value).IsEqualTo(index + 1L);

        return value;
    }

    private Task<CacheSdk.CacheValueResult<long>> ReadAsync(string key, CancellationToken token) => Eventually.SucceedsAsync(
        (Cache: _cache, Key: key),
        static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
        TimeSpan.FromSeconds(20),
        [],
        token);
}
