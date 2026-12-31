using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Core;
using Squirix.Internal.Cluster.Transport;

namespace Squirix.Internal;

/// <summary>Partitions a non-atomic batch by the current native route and retains each caller position.</summary>
internal static class RemoteBatch
{
    internal static async Task<IReadOnlyList<CacheBatchItemResult<TResult>>> RunAsync<TItem, TState, TResult>(
        IReadOnlyList<TItem> items,
        Func<TItem, string> keyOf,
        Func<TState, CancellationToken, ValueTask<NativeClusterTopology?>> topology,
        TState state,
        Func<TState, TItem, CancellationToken, Task<TResult>> call,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(items);
        var count = items.Count;
        if (count == 0)
            return [];

        var pending = new (string Key, TItem Value)[count];
        for (var i = 0; i < count; i++)
        {
            var item = items[i];
            var key = keyOf(item);
            KeyInputValidator.Validate(key, nameof(items));
            pending[i] = (key, item);
        }

        var view = await topology(state, token).ConfigureAwait(false);
        var results = new CacheBatchItemResult<TResult>[count];
        if (view == null)
        {
            await RunGroupAsync(null, pending, results, state, call, token).ConfigureAwait(false);
            return results;
        }

        var groups = Group(pending, view);
        var calls = new Task[groups.Count];
        var groupIndex = 0;
        foreach (var group in groups.Values)
            calls[groupIndex++] = RunGroupAsync(group, pending, results, state, call, token);

        await Task.WhenAll(calls).ConfigureAwait(false);
        return results;
    }

    private static Dictionary<string, List<int>> Group<TItem>((string Key, TItem Value)[] items, NativeClusterTopology topology)
    {
        var groups = new Dictionary<string, List<int>>(StringComparer.Ordinal);
        for (var index = 0; index < items.Length; index++)
        {
            var destination = topology.GroupFor(items[index].Key);
            if (!groups.TryGetValue(destination, out var group))
            {
                group = [];
                groups.Add(destination, group);
            }

            group.Add(index);
        }

        return groups;
    }

    private static async Task RunGroupAsync<TItem, TState, TResult>(
        List<int>? positions,
        (string Key, TItem Value)[] items,
        CacheBatchItemResult<TResult>[] results,
        TState state,
        Func<TState, TItem, CancellationToken, Task<TResult>> call,
        CancellationToken token)
    {
        var count = positions?.Count ?? items.Length;
        for (var i = 0; i < count; i++)
        {
            var position = positions == null ? i : positions[i];
            token.ThrowIfCancellationRequested();
            try
            {
                var reply = await call(state, items[position].Value, token).ConfigureAwait(false);
                results[position] = new CacheBatchItemResult<TResult>(reply, null);
            }
            catch (Exception error) when (!token.IsCancellationRequested)
            {
                results[position] = new CacheBatchItemResult<TResult>(default, error);
            }
        }
    }
}
