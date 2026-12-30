using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.App.Decorators;

/// <summary>Appends journal records for local-owner core mutations.</summary>
/// <remarks>
/// A touch, an expiration removal and an update journal a put of the entry they decided, read once under the mutation gate. When a raw
/// reader is supplied the decision read leaves eviction order alone, so the memory apply is the only access that counts.
/// </remarks>
/// <typeparam name="T">The cache value type.</typeparam>
[Immutable]
internal sealed partial class JournalLoggingCacheDecorator<T> : IRequestCache<T>, IReplicaCacheMutations<T>
{
    private readonly ICacheOwner<T>? _capacityCache;
    private readonly DurableMutationExecutor _executor;
    private readonly IRequestCache<T> _inner;
    private readonly IJournalCoordinator _journal;
    private readonly string? _orderedReadCacheName;
    private readonly ICacheRawReader<T> _rawReader;
    private readonly TimeProvider _timeProvider;

    internal JournalLoggingCacheDecorator(
        IRequestCache<T> inner,
        IJournalCoordinator journal,
        DurableMutationExecutor durableMutations,
        TimeProvider timeProvider,
        ICacheRawReader<T> rawReader,
        string? orderedReadCacheName = null,
        ICacheOwner<T>? capacityCache = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(durableMutations);
        ArgumentNullException.ThrowIfNull(rawReader);
        _inner = inner;
        _journal = journal;
        _executor = durableMutations;
        _timeProvider = timeProvider;
        _rawReader = rawReader;
        _capacityCache = capacityCache;
        _orderedReadCacheName = orderedReadCacheName;
        DistributedAccess = new DistributedAccessOperations(this);
    }

    internal bool CombineLocalWrites { private get; init; }

    internal ReplacementAdmission<T>? ReplacementAdmission { private get; init; }

    private bool CanCombine => CombineLocalWrites && _capacityCache == null;

    private DateTime UtcNow => _timeProvider.GetUtcNow().UtcDateTime;

    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        RemoveAsync(operationId, cacheKey, false, cancellationToken, request?.LogScope);

    public ValueTask<bool> RemoveAsync(
        string operationId,
        CacheKey cacheKey,
        bool replicaApply,
        CancellationToken cancellationToken,
        object? scope = null,
        ReplicaEntryOrigin retiredThrough = default)
    {
        var ordered = string.Equals(cacheKey.Namespace, _orderedReadCacheName, StringComparison.Ordinal);
        if (CanCombine && ordered && !replicaApply && !retiredThrough.IsKnown)
        {
            var command = new Mutation(this, cacheKey, Change.Delete, cancellationToken);
            return Mutation.RunAsync(command, scope);
        }

        return _executor.ExecuteAsync(
            cacheKey,
            ordered || retiredThrough.IsKnown ? EvaluateRemovePreconditionAsync : static (_, _) => ValueTask.FromResult(DurableMutationCondition<bool>.Apply()),
            new DurableMutationPipeline<RemoveMutationArgs, bool>(
                new RemoveMutationArgs(this, cacheKey, operationId, ordered ? new StrongBox<bool>() : null) { RetiredThrough = retiredThrough },
                static (s, ownership, ct) => ownership.Target(s.Self._journal).AppendRemoveAsync(ownership, s.Key, ct),
                ordered ? ApplyOrderedRemoveAsync : static (s, ct) => s.Self._inner.RemoveAsync(s.OperationId, s.Key, ct),
                entryBound: 0),
            cancellationToken,
            replicaApply,
            scope);

        static async ValueTask<DurableMutationCondition<bool>> EvaluateRemovePreconditionAsync(RemoveMutationArgs state, CancellationToken cancellationToken)
        {
            var current = state.RetiredThrough.IsKnown
                ? state.Self._rawReader.GetEntryRaw(state.Key, cancellationToken)
                : await state.Self.ReadCurrentAsync(state.Key, cancellationToken).ConfigureAwait(false);

            var origin = current?.ReplicaOrigin ?? default;
            if (state.RetiredThrough.IsKnown && (!origin.IsKnown || origin.Group != state.RetiredThrough.Group || origin.Index > state.RetiredThrough.Index))
                return DurableMutationCondition<bool>.Skip(false);

            // A missing value can still have a put in the journal, including a value expired by this process's clock.
            if (state.RecordedPresence is { } presence)
                presence.Value = current != null;

            return DurableMutationCondition<bool>.Apply();
        }

        static async ValueTask<bool> ApplyOrderedRemoveAsync(RemoveMutationArgs state, CancellationToken cancellationToken)
        {
            // Report presence at the decision point even if the deadline passes while the journal flushes.
            _ = await state.Self._inner.RemoveAsync(state.OperationId, state.Key, cancellationToken).ConfigureAwait(false);
            return state.RecordedPresence!.Value;
        }
    }

    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return CanCombine
            ? Mutation.RunAsync(new Mutation(this, cacheKey, Change.Persist, cancellationToken), request?.LogScope)
            : ExecuteDecidedUpsertAsync(
                operationId,
                cacheKey,
                default(NoDecisionArgs),
                static (current, _, _, _) => current.ExpiresUtc == null ? null : new NodeCacheEntry<T>(current.Value, current.Version, tags: current.Tags),
                (null, request?.LogScope),
                cancellationToken);
    }

    public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<T> entry, CancellationToken cancellationToken, ICacheRequestContext? request = null) =>
        SetCoreAsync(operationId, cacheKey, entry, null, (false, request?.LogScope), cancellationToken, request);

    public ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        int? encodedLength,
        (bool ReplicaApply, object? Scope) mutation,
        CancellationToken cancellationToken) =>
        SetCoreAsync(operationId, cacheKey, entry, encodedLength, mutation, cancellationToken);

    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        return CanCombine
            ? Mutation.RunAsync(new Mutation(this, cacheKey, Change.Touch, cancellationToken) { Ttl = expiration }, request?.LogScope)
            : ExecuteDecidedUpsertAsync(
                operationId,
                cacheKey,
                expiration,
                static (current, now, ttl, _) => new NodeCacheEntry<T>(
                    current.Value,
                    current.Version,
                    JournalEntryExpirationMaterializer.NormalizeDeadline(now.SaturatedAdd(ttl)),
                    tags: current.Tags),
                (null, request?.LogScope),
                cancellationToken);
    }

    public ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var durable = ResolveExpiration(entry);
        var prepared = JournalEntryPayload.PrepareEncode(durable);
        return CanCombine && Mutation.IsPlain(entry)
            ? Mutation.RunAsync(new Mutation(this, cacheKey, Change.Add, cancellationToken) { Entry = durable, Prepared = prepared, Request = request }, request?.LogScope)
            : TryAddEntryWithPreparedPayloadAsync(operationId, cacheKey, durable, prepared, request?.LogScope, cancellationToken);
    }

    public ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        return ExecuteDecidedUpsertAsync(
            string.Empty,
            cacheKey,
            (Admission: ReplacementAdmission, Key: cacheKey, Entry: entry),
            static (current, now, args, upsert) =>
            {
                var replacement = JournalEntryExpirationMaterializer.ForDurableWrite(args.Entry, now);
                upsert.ReserveGrowth(args.Admission, args.Key, current, replacement);
                return replacement;
            },
            (null, request?.LogScope),
            cancellationToken);
    }

    /// <inheritdoc />
    /// <remarks>The new value is validated first, so an oversized or unserializable value is rejected even when the key is absent.</remarks>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, T? value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        // Normalize and validate before the mutation gate. Immutable JSON is already serialized; other values are snapshotted here.
        using var prepared = JournalEntryPayload.PrepareValue(value);
        return CanCombine
            ? await Mutation.RunAsync(new Mutation(this, cacheKey, Change.Update, cancellationToken) { Value = value, PreparedValue = prepared }, request?.LogScope).ConfigureAwait(false)
            : await ExecuteDecidedUpsertAsync(
                operationId,
                cacheKey,
                value,
                static (current, _, replacement, _) => new NodeCacheEntry<T>(
                    replacement,
                    current.Version,
                    JournalEntryExpirationMaterializer.NormalizeDeadline(current.ExpiresUtc),
                    tags: current.Tags),
                (prepared, request?.LogScope),
                cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Fixes a relative expiration to an absolute deadline on this decorator's clock. The journal frame and the
    /// in-memory apply must both receive the resolved entry, so replay restores the exact deadline memory holds.
    /// </summary>
    /// <param name="entry">The entry to write.</param>
    /// <returns>The entry with only an absolute deadline.</returns>
    internal NodeCacheEntry<T> ResolveExpiration(NodeCacheEntry<T> entry) => JournalEntryExpirationMaterializer.ForDurableWrite(entry, UtcNow);

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    internal async ValueTask SetCoreAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> original,
        int? encodedLength,
        (bool ReplicaApply, object? Scope) mutation,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var entry = ResolveExpiration(original);
        var prepared = encodedLength is { } length && original.Expiration == null ? JournalEntryPayload.PrepareEncode(entry, length) : JournalEntryPayload.PrepareEncode(entry);
        if (CanCombine && !mutation.ReplicaApply && Mutation.IsPlain(original))
        {
            _ = await Mutation.RunAsync(new Mutation(this, cacheKey, Change.Set, cancellationToken) { Entry = entry, Prepared = prepared, Request = request }, mutation.Scope).ConfigureAwait(false);
            return;
        }

        var payload = new JournalPutPayload(prepared);
        _ = await _executor.ExecuteAsync(
            cacheKey,
            static (_, _) => ValueTask.FromResult(DurableMutationCondition<bool>.Apply()),
            new DurableMutationPipeline<(JournalLoggingCacheDecorator<T> Self, PutJournalArgs Journal, SetMemoryArgs Memory), bool>(
                (this, new PutJournalArgs(cacheKey, payload),
                    new SetMemoryArgs(operationId, cacheKey, entry, payload.Length, _capacityCache == null ? null : new CapacityDecision())),
                static (s, ownership, ct) => CapacityDecision.AppendPutAsync(s.Self, in ownership, s.Journal.CacheKey, s.Journal.Payload, s.Memory.Capacity, ct),
                static (s, ct) => s.Self.ApplySetEntryAsync(s.Memory, ct),
                entryBound: payload.Length),
            cancellationToken,
            mutation.ReplicaApply,
            mutation.Scope).ConfigureAwait(false);
    }

    private static async ValueTask<DurableMutationCondition<bool>> EvaluateDecidedUpsertAsync<TArgs>(DecidedUpsertState<TArgs> state, CancellationToken cancellationToken)
    {
        var current = await state.Self.ReadCurrentAsync(state.CacheKey, cancellationToken).ConfigureAwait(false);
        if (current == null)
            return DurableMutationCondition<bool>.Skip(false);

        var decided = state.Decide(current, state.Self.UtcNow, state.Args, state.Upsert);
        if (decided == null)
            return DurableMutationCondition<bool>.Skip(false);

        var prepared = state.PreparedValue is { } value ? PreparedJournalEntryBase.WithValue(decided, value) : JournalEntryPayload.PrepareEncode(decided);
        state.Upsert.Set(decided, prepared);
        return DurableMutationCondition<bool>.Apply();
    }

    private async ValueTask<bool> ApplySetEntryAsync(SetMemoryArgs args, CancellationToken cancellationToken)
    {
        if (args.Capacity is { } capacity)
            _ = _capacityCache!.SetJournaled(args.CacheKey, args.Entry, args.EncodedLength, cancellationToken, capacity.Victim);
        else
            await _inner.SetEntryAsync(args.OperationId, args.CacheKey, args.Entry, args.EncodedLength, cancellationToken).ConfigureAwait(false);

        return true;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<bool> ExecuteDecidedUpsertAsync<TArgs>(
        string operationId,
        CacheKey cacheKey,
        TArgs args,
        Func<NodeCacheEntry<T>, DateTime, TArgs, DecidedUpsert, NodeCacheEntry<T>?> decide,
        (PreparedJournalValue? Value, object? Scope) journal,
        CancellationToken cancellationToken)
    {
        using var upsert = new DecidedUpsert();
        var state = new DecidedUpsertState<TArgs>(this, operationId, cacheKey, args, decide, journal.Value, upsert);
        return await _executor.ExecuteAsync(
            cacheKey,
            static (s, ct) => EvaluateDecidedUpsertAsync(s, ct),
            new DurableMutationPipeline<DecidedUpsertState<TArgs>, bool>(
                state,
                static (s, ownership, ct) => ownership.Target(s.Self._journal).AppendPutAsync(ownership, s.CacheKey, s.Upsert.Payload, ct),
                static (s, ct) => ApplyDecidedAsync(s, ct)),
            cancellationToken,
            false,
            journal.Scope).ConfigureAwait(false);

        static async ValueTask<bool> ApplyDecidedAsync(DecidedUpsertState<TArgs> state, CancellationToken cancellationToken)
        {
            var entry = state.Upsert.Entry ?? ThrowHelper.Throw<NodeCacheEntry<T>>(new InvalidOperationException("The decided entry was not prepared."));
            await state.Self._inner.SetEntryAsync(state.OperationId, state.CacheKey, entry, state.Upsert.Payload.Length, cancellationToken).ConfigureAwait(false);
            state.Upsert.ReleaseGrowth();
            return true;
        }
    }

    private async ValueTask<NodeCacheEntry<T>?> ReadCurrentAsync(CacheKey cacheKey, CancellationToken cancellationToken)
    {
        // The raw read leaves eviction order alone; liveness is judged on this decorator's clock, the one the decision uses.
        var raw = _rawReader.GetEntryRaw(cacheKey, cancellationToken);
        if (raw is not { ExpiresUtc: { } expiresUtc } || expiresUtc > UtcNow)
            return raw;

        // The dead node is still in memory because the sweep may not have removed it yet: a lazy-expiring read drops it, and order no longer matters for it.
        _ = await _inner.GetEntryAsync(cacheKey, cancellationToken).ConfigureAwait(false);
        return null;
    }

    private ValueTask<bool> TryAddEntryWithPreparedPayloadAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<T> entry,
        PreparedJournalEntryBase prepared,
        object? scope,
        CancellationToken cancellationToken)
    {
        var args = new TryAddMutationArgs(operationId, cacheKey, entry, prepared, _capacityCache == null ? null : new CapacityDecision());
        return _executor.ExecuteAsync(
            cacheKey,
            static (s, ct) => EvaluateTryAddPreconditionAsync(s.Self, s.Args, ct),
            new DurableMutationPipeline<(JournalLoggingCacheDecorator<T> Self, TryAddMutationArgs Args), bool>(
                (this, args),
                static (s, ownership, ct) => CapacityDecision.AppendPutAsync(s.Self, in ownership, s.Args.CacheKey, new JournalPutPayload(s.Args.Prepared), s.Args.Capacity, ct),
                static (s, ct) => s.Args.Capacity is { } capacity
                    ? ValueTask.FromResult(s.Self._capacityCache!.TryAddJournaled(s.Args.CacheKey, s.Args.Entry, s.Args.Prepared.EncodedLength, ct, capacity.Victim))
                    : s.Self._inner.TryAddEntryAsync(s.Args.OperationId, s.Args.CacheKey, s.Args.Entry, s.Args.Prepared.EncodedLength, ct),
                static (s, actual) =>
                {
                    // The precondition predicted an add under the key lock: an apply that refused it leaves a put frame the memory never took.
                    if (!actual)
                    {
                        var failure = new InvalidOperationException("an add predicted to take effect was refused by memory after its journal frame entered the ring.");
                        if (s.Self._executor.Wal != null)
                            throw failure;

                        s.Self._journal.FailJournalPipeline(failure);
                    }
                },
                prepared.EncodedLength),
            cancellationToken,
            false,
            scope);

        static async ValueTask<DurableMutationCondition<bool>> EvaluateTryAddPreconditionAsync(
            JournalLoggingCacheDecorator<T> self,
            TryAddMutationArgs args,
            CancellationToken cancellationToken)
        {
            var existing = await self._inner.GetValueAsync(args.CacheKey, cancellationToken).ConfigureAwait(false);
            return existing.Found ? DurableMutationCondition<bool>.Skip(false) : DurableMutationCondition<bool>.Apply();
        }
    }

    [Immutable]
    private readonly record struct DecidedUpsertState<TArgs>(
        JournalLoggingCacheDecorator<T> Self,
        string OperationId,
        CacheKey CacheKey,
        TArgs Args,
        Func<NodeCacheEntry<T>, DateTime, TArgs, DecidedUpsert, NodeCacheEntry<T>?> Decide,
        PreparedJournalValue? PreparedValue,
        DecidedUpsert Upsert);

    /// <summary>Decision arguments for a mutation that needs none.</summary>
    [Immutable]
    private readonly record struct NoDecisionArgs;

    [Immutable]
    private readonly record struct PutJournalArgs(CacheKey CacheKey, JournalPutPayload Payload);

    [Immutable]
    private readonly record struct RemoveMutationArgs(JournalLoggingCacheDecorator<T> Self, CacheKey Key, string OperationId, StrongBox<bool>? RecordedPresence)
    {
        internal ReplicaEntryOrigin RetiredThrough { get; init; }
    }

    [Immutable]
    private readonly record struct SetMemoryArgs(string OperationId, CacheKey CacheKey, NodeCacheEntry<T> Entry, int EncodedLength, CapacityDecision? Capacity);

    [Immutable]
    private readonly record struct TryAddMutationArgs(
        string OperationId,
        CacheKey CacheKey,
        NodeCacheEntry<T> Entry,
        PreparedJournalEntryBase Prepared,
        CapacityDecision? Capacity);

    [Mutable]
    private sealed class CapacityDecision
    {
        internal CacheKey? Victim { get; private set; }

        internal static ValueTask AppendPutAsync(
            JournalLoggingCacheDecorator<T> cache,
            in JournalAppendContext ownership,
            CacheKey key,
            in JournalPutPayload payload,
            CapacityDecision? capacity,
            CancellationToken cancellationToken)
        {
            if (capacity == null)
                return ownership.Target(cache._journal).AppendPutAsync(ownership, key, payload, cancellationToken);
            capacity.Victim = cache._capacityCache!.SelectCapacityVictim(key);
            return capacity.Victim is { } victim
                ? ownership.Target(cache._journal).AppendPutWithEvictionAsync(ownership, key, payload, victim.Key, cancellationToken)
                : ownership.Target(cache._journal).AppendPutAsync(ownership, key, payload, cancellationToken);
        }
    }

    /// <summary>Carries the entry a precondition decided and its prepared journal payload from the precondition to the append and apply stages.</summary>
    [Mutable]
    private sealed class DecidedUpsert : IDisposable
    {
        private ReplacementAdmission<T>? _admission;
        private long _reservedGrowth;

        internal NodeCacheEntry<T>? Entry { get; private set; }

        internal JournalPutPayload Payload { get; private set; }

        public void Dispose() => ReleaseGrowth();

        internal void ReleaseGrowth()
        {
            if (_reservedGrowth == 0)
                return;

            _admission!.ReleaseJournalGrowth(_reservedGrowth);
            _reservedGrowth = 0;
        }

        internal void ReserveGrowth(ReplacementAdmission<T>? admission, CacheKey key, NodeCacheEntry<T> current, NodeCacheEntry<T> replacement)
        {
            _reservedGrowth = admission?.ReserveJournalGrowth(key, current, replacement) ?? 0;
            _admission = admission;
        }

        internal void Set(NodeCacheEntry<T> entry, PreparedJournalEntryBase prepared)
        {
            Entry = entry;
            Payload = new JournalPutPayload(prepared);
        }
    }
}
