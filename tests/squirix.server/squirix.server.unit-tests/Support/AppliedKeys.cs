using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;

namespace Squirix.Server.UnitTests.Support;

/// <summary>In-memory model of the cache keys a durable mutation applied, with per-key apply signals.</summary>
[ThreadSafe]
internal sealed class AppliedKeys
{
    private readonly ConcurrentDictionary<string, TaskCompletionSource> _applied = new(StringComparer.Ordinal);

    /// <summary>Gets the applied keys in <see cref="StallableJournal.Describe" /> form.</summary>
    internal string Snapshot
    {
        get
        {
            var keys = new List<string>();
            foreach (var (key, signal) in _applied)
            {
                if (signal.Task.IsCompleted)
                    keys.Add(key);
            }

            return StallableJournal.Describe(keys);
        }
    }

    /// <summary>Runs one add-if-absent through <paramref name="executor" />: the precondition skips with 0 when the key is already applied, otherwise the put is journaled and applied.</summary>
    /// <param name="executor">Executor under test.</param>
    /// <param name="journal">Journal the executor writes to.</param>
    /// <param name="key">Default-namespace key to add.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <returns>The mutation task; 1 when the key was added, 0 when it was already present.</returns>
    internal Task<int> AddIfAbsentAsync(DurableMutationExecutor executor, IJournalCoordinator journal, string key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(executor);
        var cacheKey = CacheKey.Default(key);
        return executor.ExecuteAsync(
            cacheKey,
            static (s, _) => new ValueTask<DurableMutationCondition<int>>(s.Memory.Contains(s.Key) ? DurableMutationCondition<int>.Skip(0) : DurableMutationCondition<int>.Apply()),
            new DurableMutationPipeline<(IJournalCoordinator Journal, CacheKey Key, byte[] Payload, AppliedKeys Memory), int>(
                (journal, cacheKey, JournalEntryPayloadKit.EncodePut(key), this),
                static (s, ownership, ct) => ownership.Target(s.Journal).AppendPutAsync(ownership, s.Key, s.Payload, ct),
                static (s, _) => s.Memory.ApplyAsync(s.Key)),
            cancellationToken).AsTask();
    }

    /// <summary>Runs one put through <paramref name="executor" />: journal append of <paramref name="key" />, then its memory apply.</summary>
    /// <param name="executor">Executor under test.</param>
    /// <param name="journal">Journal the executor writes to.</param>
    /// <param name="key">Default-namespace key to put.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <returns>The mutation task.</returns>
    internal Task<int> PutAsync(DurableMutationExecutor executor, IJournalCoordinator journal, string key, CancellationToken cancellationToken) =>
        PutAsync(executor, journal, key, key, cancellationToken);

    /// <summary>Runs one put of <paramref name="value" /> under <paramref name="key" /> through <paramref name="executor" />.</summary>
    /// <param name="executor">Executor under test.</param>
    /// <param name="journal">Journal the executor writes to.</param>
    /// <param name="key">Default-namespace key to put.</param>
    /// <param name="value">Cache value encoded into the put frame.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <param name="replicaApply">Whether the mutation is already durable in the group log.</param>
    /// <param name="scope">Request correlation fields.</param>
    /// <returns>The mutation task.</returns>
    internal Task<int> PutAsync(
        DurableMutationExecutor executor,
        IJournalCoordinator journal,
        string key,
        string value,
        CancellationToken cancellationToken,
        bool replicaApply = false,
        object? scope = null)
    {
        ArgumentNullException.ThrowIfNull(executor);
        var cacheKey = CacheKey.Default(key);
        var payload = JournalEntryPayloadKit.EncodePut(value);
        return executor.ExecuteAsync(
            cacheKey,
            static (_, _) => new ValueTask<DurableMutationCondition<int>>(DurableMutationCondition<int>.Apply()),
            new DurableMutationPipeline<(IJournalCoordinator Journal, CacheKey Key, byte[] Payload, AppliedKeys Memory), int>(
                (journal, cacheKey, payload, this),
                static (s, ownership, ct) => ownership.Target(s.Journal).AppendPutAsync(ownership, s.Key, s.Payload, ct),
                static (s, _) => s.Memory.ApplyAsync(s.Key),
                entryBound: payload.Length),
            cancellationToken,
            replicaApply,
            scope).AsTask();
    }

    /// <summary>Runs one remove through <paramref name="executor" />: journal append of the removal, then its memory apply.</summary>
    /// <param name="executor">Executor under test.</param>
    /// <param name="journal">Journal the executor writes to.</param>
    /// <param name="key">Default-namespace key to remove.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <returns>The mutation task.</returns>
    internal Task<int> RemoveAsync(DurableMutationExecutor executor, IJournalCoordinator journal, string key, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(executor);
        var cacheKey = CacheKey.Default(key);
        return executor.ExecuteAsync(
            cacheKey,
            static (_, _) => new ValueTask<DurableMutationCondition<int>>(DurableMutationCondition<int>.Apply()),
            new DurableMutationPipeline<(IJournalCoordinator Journal, CacheKey Key, AppliedKeys Memory), int>(
                (journal, cacheKey, this),
                static (s, ownership, ct) => ownership.Target(s.Journal).AppendRemoveAsync(ownership, s.Key, ct),
                static (s, _) => s.Memory.UnapplyAsync(s.Key)),
            cancellationToken).AsTask();
    }

    internal ValueTask<int> ApplyAsync(CacheKey key)
    {
        _ = Signal(key).TrySetResult();
        return ValueTask.FromResult(1);
    }

    private bool Contains(CacheKey key) => _applied.TryGetValue(key.ToString(), out var signal) && signal.Task.IsCompleted;

    private TaskCompletionSource Signal(CacheKey key) =>
        _applied.GetOrAdd(key.ToString(), static _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

    private ValueTask<int> UnapplyAsync(CacheKey key)
    {
        _ = _applied.TryRemove(key.ToString(), out _);
        return ValueTask.FromResult(1);
    }
}
