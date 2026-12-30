using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.App;

[Mutable]
internal sealed class DurableMutationExecutor
{
    private const string SkipResultRequiresShouldApplyFalse = "SkipResult is only set when ShouldApply is false.";

    private readonly IJournalCoordinator _journal;
    private readonly KeyedAsyncLock<CacheKey> _keyLocks = new();
    private readonly IServerLogger<DurableMutationExecutor> _logger;
    private readonly bool _serializeNamespace;

    internal DurableMutationExecutor(IJournalCoordinator journal, IServerLogger<DurableMutationExecutor> logger, bool serializeNamespace = false)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(logger);
        _journal = journal;
        _logger = logger;
        _serializeNamespace = serializeNamespace;
    }

    internal interface IGroup<TResult> : KeyedAsyncLock<CacheKey>.IWaiter
    {
        Task<TResult> Completion { get; }

        int? EntryBound => null;

        void Queued();
    }

    /// <summary>Gets the number of keys currently held or awaited by keyed cache operations.</summary>
    internal int HeldKeyCount => _keyLocks.Count;

    internal WalMutationRoute? Wal { get; init; }

    internal ValueTask<TResult> ExecuteAsync<TState, TResult>(
        CacheKey conflictKey,
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        DurableMutationPipeline<TState, TResult> pipeline,
        CancellationToken cancellationToken,
        bool replicaApply = false,
        object? scope = null,
        IGroup<TResult>? group = null)
    {
        ArgumentNullException.ThrowIfNull(precondition);
        ArgumentNullException.ThrowIfNull(pipeline.AppendJournal);
        ArgumentNullException.ThrowIfNull(pipeline.ApplyMemory);

        // A bounded durable put can write two keys. Keep its capacity decision stable until apply by serializing writes in its namespace.
        // The pre-apply durability wait still runs outside the global mutation gate and unrelated namespaces can share a flush.
        return ExecuteKeyedAsync(conflictKey, precondition, pipeline, replicaApply, scope, group, cancellationToken);
    }

    internal async ValueTask<TResult> ReadUnderMutationLockAsync<TState, TResult>(
        CacheKey key,
        TState state,
        Func<TState, CacheKey, CancellationToken, ValueTask<TResult>> read,
        CancellationToken cancellationToken)
    {
        // A read must not observe the old deadline crossing while a replacement waits for its durable flush.
        using var lease = await _keyLocks.LockAsync(MutationLockKey(key), cancellationToken).ConfigureAwait(false);
        return await read(state, key, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<TResult> ApplyAfterRingEntryAsync<TState, TResult>(TState state, Func<TState, CancellationToken, ValueTask<TResult>> applyMemory)
    {
        try
        {
            return await applyMemory(state, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Memory can no longer match the journal, and a retry would apply the frame twice: fail-stop instead.
            _journal.FailJournalPipeline(new InvalidOperationException("memory apply failed after its journal frame entered the ring.", ex));
            throw;
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<TResult> ExecuteKeyedAsync<TState, TResult>(
        CacheKey conflictKey,
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        DurableMutationPipeline<TState, TResult> pipeline,
        bool replicaApply,
        object? scope,
        IGroup<TResult>? group,
        CancellationToken cancellationToken)
    {
        await _journal.WaitForStartupAsync(cancellationToken).ConfigureAwait(false);

        // A queued owner also serves followers. Cancellation is decided individually at take.
        if (group != null)
            cancellationToken = CancellationToken.None;
        var acquisition = _keyLocks.LockAsync(MutationLockKey(conflictKey), cancellationToken, group);
        group?.Queued();
        using var keyLease = await acquisition.ConfigureAwait(false);
        if (keyLease.Owner == null)
            return await group!.Completion.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        if (Wal != null)
        {
            var bound = group == null ? pipeline.EntryBound : group.EntryBound;
            var reservation = await Wal.ReserveAsync(conflictKey, bound, _serializeNamespace, cancellationToken).ConfigureAwait(false);
            return await ExecuteReservedAsync(reservation, precondition, pipeline, replicaApply, scope).ConfigureAwait(false);
        }

        return await ExecuteFrameAsync(precondition, pipeline, replicaApply, scope, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<TResult> ExecuteFrameAsync<TState, TResult>(
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        DurableMutationPipeline<TState, TResult> pipeline,
        bool replicaApply,
        object? scope,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var state = new KeyedExecutionState { LogScope = scope };
            var plan = await PrepareUnderBarrierAsync(state, precondition, pipeline, cancellationToken).ConfigureAwait(false);

            if (plan.IsCutPending)
            {
                // A snapshot cut closed admission: nothing was run or appended, so waiting is cancellable and a cancellation is a definite failure.
                // The gate is released while waiting, which lets the cut take it; the key lock stays held, and the cut takes no key lock.
                await _journal.InFlightApplyGate.WaitOpenAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }

            if (!plan.ShouldApply)
                return plan.SkipResult!;

            try
            {
                // The frame is on the ring: from here only a journal failure or shutdown may stop the apply, never the caller. Memory is applied
                // only once the frame is covered by a completed flush, so a reader never sees a value a crash or a flush failure could lose.
                // Replicated applies are already durable in the group log.
                if (!replicaApply)
                    await _journal.AwaitDurabilityCommitAsync(CancellationToken.None).ConfigureAwait(false);

                // The apply slot stays held across the wait above, so a snapshot cut waits for this write and covers it.
                var result = await _journal.ExecuteUnderSnapshotBarrierAsync(
                    new KeyedApplyWithState<TState, TResult>(this, state, pipeline.State, pipeline.ApplyMemory),
                    static (s, _, _) =>
                    {
                        s.ExecutionState.MemoryApplyStarted = true;
                        return s.Mutator.ApplyAfterRingEntryAsync(s.State, s.ApplyMemory);
                    },
                    CancellationToken.None).ConfigureAwait(false);
                pipeline.AfterApply?.Invoke(pipeline.State, result); // outside the gate, apply slot still held
                return result;
            }
            catch (Exception ex) when (!state.MemoryApplyStarted)
            {
                // Shutdown or the failure latch ended the durability wait or the gate re-acquire: the outcome is unknown, not failed.
                throw ReportCommitOutcomeUnknown(ex, state.LogScope);
            }
            finally
            {
                if (state.PendingMemoryApply)
                    _journal.InFlightApplyGate.Exit();
            }
        }
    }

    private async ValueTask<TResult> ExecuteReservedAsync<TState, TResult>(
        WalReservation reservation,
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        DurableMutationPipeline<TState, TResult> pipeline,
        bool replicaApply,
        object? scope)
    {
        // Retain the conflict lease through apply, including a replica already committed in Raft.
        try
        {
            var decision = await precondition(pipeline.State, CancellationToken.None).ConfigureAwait(false);
            if (!decision.ShouldApply)
                return decision.SkipResult ?? ThrowHelper.Throw<TResult>(new InvalidOperationException(SkipResultRequiresShouldApplyFalse));

            if (replicaApply)
                reservation.MarkReplica();

            var context = new JournalAppendContext { Destination = reservation };
            await pipeline.AppendJournal(pipeline.State, context, CancellationToken.None).ConfigureAwait(false);
            if (reservation.IsTaken)
                throw new InvalidOperationException("The mutation did not publish its reserved WAL effect.");
        }
        finally
        {
            if (reservation.IsTaken)
                reservation.Abort();
        }

        try
        {
            return await reservation.ApplyAsync(pipeline, static async (work, token) =>
            {
                var result = await work.ApplyMemory(work.State, token).ConfigureAwait(false);
                work.AfterApply?.Invoke(work.State, result);
                return result;
            }).ConfigureAwait(false);
        }
        catch (Exception error) when (!replicaApply && !reservation.Completion.IsCompletedSuccessfully)
        {
            throw ReportCommitOutcomeUnknown(error, scope);
        }
        catch (Exception error)
        {
            _journal.FailJournalPipeline(error);
            throw;
        }
    }

    private CacheKey MutationLockKey(CacheKey key) => _serializeNamespace ? key with { Key = string.Empty } : key;

    private async ValueTask<DurableMutationPlan<TResult>> PrepareKeyedPlanCoreAsync<TState, TResult>(
        KeyedExecutionState state,
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        TState mutationState,
        Func<TState, JournalAppendContext, CancellationToken, ValueTask> appendJournal,
        JournalAppendContext ownership,
        CancellationToken cancellationToken)
    {
        // Admission is decided first, under the gate: a pending snapshot cut refuses new writers so it can drain the admitted ones.
        if (!_journal.InFlightApplyGate.TryEnter())
            return DurableMutationPlan<TResult>.CutPending();

        state.PendingMemoryApply = true;
        DurableMutationCondition<TResult> decision;
        try
        {
            decision = await precondition(mutationState, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            RollbackKeyedBarrierState(state);
            throw;
        }

        if (!decision.ShouldApply)
        {
            RollbackKeyedBarrierState(state);
            return DurableMutationPlan<TResult>.Skip(decision.SkipResult ?? ThrowHelper.Throw<TResult>(new InvalidOperationException(SkipResultRequiresShouldApplyFalse)));
        }

        try
        {
            await appendJournal(mutationState, ownership, cancellationToken).ConfigureAwait(false);
            return DurableMutationPlan<TResult>.Apply();
        }
        catch (JournalPostEnqueueFaultException ex)
        {
            // The frame is on the ring, but shutdown or the failure latch closed the journal, so its memory apply never runs in this process:
            // release the apply slot exactly once, as for a failed append, yet report the outcome as unknown, not failed.
            RollbackKeyedBarrierState(state);
            throw ReportCommitOutcomeUnknown(ex.InnerException ?? ex, state.LogScope);
        }
        catch
        {
            // Any other failure is definite: a capacity rejection or a refused append never reaches the ring, and a post-enqueue fault is handled
            // above. The apply slot must be released for every exit, or a snapshot cut would wait for it for ever.
            RollbackKeyedBarrierState(state);
            throw;
        }
    }

    private ValueTask<DurableMutationPlan<TResult>> PrepareUnderBarrierAsync<TState, TResult>(
        KeyedExecutionState state,
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        DurableMutationPipeline<TState, TResult> pipeline,
        CancellationToken cancellationToken) => _journal.ExecuteAppendBarrierAsync(
        new KeyedPrepareWithPipelineState<TState, TResult>(this, state, precondition, pipeline.State, pipeline.AppendJournal),
        static (s, ownership, ct) => s.Mutator.PrepareKeyedPlanCoreAsync(s.ExecutionState, s.Precondition, s.State, s.AppendJournal, ownership, ct),
        cancellationToken);

    /// <summary>
    /// Logs why a mutation whose frame entered the ring ended before its memory apply, and returns the stable commit-unknown contract (gRPC
    /// Unavailable with COMMIT_OUTCOME_UNKNOWN) for the caller.
    /// </summary>
    /// <param name="cause">Shutdown or journal failure that ended the wait.</param>
    /// <param name="scope">Explicit request log correlation context.</param>
    /// <returns>The exception to throw instead of <paramref name="cause" />.</returns>
    /// <remarks>The frame may be durable while this process never applied it, and a restart replays it, so the caller must not see a definite failure.</remarks>
    private SquirixException ReportCommitOutcomeUnknown(Exception cause, object? scope)
    {
        StorageLog.DurableMutationOutcomeUnknown(_logger, cause, scope);
        return ServerOpContract.CommitOutcomeUnknown();
    }

    private void RollbackKeyedBarrierState(KeyedExecutionState state)
    {
        if (!state.PendingMemoryApply)
            return;

        state.PendingMemoryApply = false;
        _journal.InFlightApplyGate.Exit();
    }

    /// <summary>Result of the journal append phase of a durable mutation.</summary>
    /// <typeparam name="TResult">Mutation result type.</typeparam>
    [Immutable]
    private readonly record struct DurableMutationPlan<TResult>
    {
        private DurableMutationPlan(bool shouldApply, TResult? skipResult, bool isCutPending = false)
        {
            ShouldApply = shouldApply;
            SkipResult = skipResult;
            IsCutPending = isCutPending;
        }

        /// <summary>Gets a value indicating whether a snapshot cut refused admission, so nothing ran and the caller must wait for the cut and retry.</summary>
        internal bool IsCutPending { get; }

        /// <summary>Gets a value indicating whether the mutation should continue to durability commit and memory apply.</summary>
        internal bool ShouldApply { get; }

        /// <summary>Gets the result returned when <see cref="ShouldApply" /> is false.</summary>
        internal TResult? SkipResult { get; }

        /// <summary>Creates a plan that continues to durability commit and memory apply.</summary>
        /// <returns>An apply plan.</returns>
        internal static DurableMutationPlan<TResult> Apply() => new(true, default);

        /// <summary>Creates a plan for a mutation a pending snapshot cut refused to admit.</summary>
        /// <returns>A cut-pending plan.</returns>
        internal static DurableMutationPlan<TResult> CutPending() => new(false, default, true);

        /// <summary>Creates a plan that skips durability commit and memory apply.</summary>
        /// <param name="result">Result to return to the caller.</param>
        /// <returns>A skip plan.</returns>
        internal static DurableMutationPlan<TResult> Skip(TResult result) => new(false, result);
    }

    [Immutable]
    private readonly record struct KeyedApplyWithState<TState, TResult>
    {
        internal KeyedApplyWithState(
            DurableMutationExecutor mutator,
            KeyedExecutionState executionState,
            TState state,
            Func<TState, CancellationToken, ValueTask<TResult>> applyMemory)
        {
            Mutator = mutator;
            ExecutionState = executionState;
            State = state;
            ApplyMemory = applyMemory;
        }

        internal Func<TState, CancellationToken, ValueTask<TResult>> ApplyMemory { get; }

        internal KeyedExecutionState ExecutionState { get; }

        internal DurableMutationExecutor Mutator { get; }

        internal TState State { get; }
    }

    [Immutable]
    private readonly record struct KeyedPrepareWithPipelineState<TState, TResult>
    {
        internal KeyedPrepareWithPipelineState(
            DurableMutationExecutor mutator,
            KeyedExecutionState executionState,
            Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
            TState state,
            Func<TState, JournalAppendContext, CancellationToken, ValueTask> appendJournal)
        {
            Mutator = mutator;
            ExecutionState = executionState;
            Precondition = precondition;
            State = state;
            AppendJournal = appendJournal;
        }

        internal Func<TState, JournalAppendContext, CancellationToken, ValueTask> AppendJournal { get; }

        internal KeyedExecutionState ExecutionState { get; }

        internal DurableMutationExecutor Mutator { get; }

        internal Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> Precondition { get; }

        internal TState State { get; }
    }

    private sealed class KeyedExecutionState
    {
        internal object? LogScope { get; init; }

        /// <summary>Gets or sets a value indicating whether the memory apply began, so its own failures are not reported as commit-unknown.</summary>
        internal bool MemoryApplyStarted { get; set; }

        internal bool PendingMemoryApply { get; set; }
    }
}
