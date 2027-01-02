using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.TestKit;

namespace Squirix.Testing.Storage;

/// <summary>Tracks keys as the durable mutation executor applies each put to memory.</summary>
[ThreadSafe]
internal sealed class AppliedKeys
{
    private readonly ConcurrentDictionary<string, byte> _applied = new(StringComparer.Ordinal);

    /// <summary>Gets the applied keys in <see cref="Describe" /> form.</summary>
    internal string Snapshot => Describe(_applied.Keys);

    internal static string Describe(IEnumerable<string> keys)
    {
        var sorted = new List<string>(keys);
        sorted.Sort(StringComparer.Ordinal);
        return string.Join(',', sorted);
    }

    /// <summary>Runs one put through <paramref name="executor" />: journal append of <paramref name="key" />, then its memory apply.</summary>
    /// <param name="executor">Executor under test.</param>
    /// <param name="key">Default-namespace key to put.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <returns>The mutation task.</returns>
    internal Task<int> PutAsync(DurableMutationExecutor executor, string key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(executor);
        var cacheKey = CacheKey.Default(key);
        var payload = JournalEntryPayloadKit.EncodePut(key);
        return executor.ExecuteAsync(
            cacheKey,
            static (_, _) => new ValueTask<DurableMutationCondition<int>>(DurableMutationCondition<int>.Apply()),
            new DurableMutationPipeline<(CacheKey Key, byte[] Payload, AppliedKeys Memory), int>(
                (cacheKey, payload, this),
                static (s, reservation) => reservation.PublishPut(s.Key, s.Payload),
                static (s, _) => s.Memory.ApplyAsync(s.Key),
                entryBound: payload.Length),
            cancellationToken).AsTask();
    }

    private ValueTask<int> ApplyAsync(CacheKey key)
    {
        _ = _applied.TryAdd(key.ToString(), 0);
        return ValueTask.FromResult(1);
    }
}
