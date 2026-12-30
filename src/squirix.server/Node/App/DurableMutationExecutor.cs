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

        (int Lane, Task Predecessor)? SessionOrder => null;

        void Queued();
    }

    /// <summary>Gets the number of keys currently held or awaited by keyed cache operations.</summary>
    internal int HeldKeyCount => _keyLocks.Count;

    internal required WalMutationRoute Wal { get; init; }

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
        // The pre-apply durability wait still runs without a global gate so unrelated namespaces can share a flush.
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

        // A session follower cannot absorb other callers. It can stop waiting for WAL space independently.
        var order = group?.SessionOrder;
        var admissionToken = group == null || order != null ? cancellationToken : CancellationToken.None;
        if (group != null)
            cancellationToken = CancellationToken.None;
        var acquisition = _keyLocks.LockAsync(MutationLockKey(conflictKey), cancellationToken, group);
        group?.Queued();
        using var keyLease = await acquisition.ConfigureAwait(false);
        if (keyLease.Owner == null)
            return await group!.Completion.WaitAsync(CancellationToken.None).ConfigureAwait(false);

        var bound = group == null ? pipeline.EntryBound : group.EntryBound;
        var reservation = await Wal.ReserveAsync(conflictKey, bound, _serializeNamespace, order?.Lane, admissionToken).ConfigureAwait(false);
        reservation.ApplyPredecessor = order?.Predecessor;
        return await ExecuteReservedAsync(reservation, precondition, pipeline, replicaApply, scope).ConfigureAwait(false);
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

            if (_journal.AppendTracer is { IsEnabled: true })
                reservation.TraceSource = _journal;

            pipeline.AppendJournal(pipeline.State, reservation);
            if (reservation.IsTaken)
                throw new InvalidOperationException("The mutation did not publish its reserved WAL effect.");
        }
        catch
        {
            reservation.TraceScope?.SetError();
            reservation.TraceScope?.Dispose();
            throw;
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
            reservation.TraceScope?.SetError();
            throw ReportCommitOutcomeUnknown(error, scope);
        }
        catch (Exception error)
        {
            reservation.TraceScope?.SetError();
            _journal.FailJournalPipeline(error);
            throw;
        }
        finally
        {
            reservation.TraceScope?.Dispose();
        }
    }

    private CacheKey MutationLockKey(CacheKey key) => _serializeNamespace ? key with { Key = string.Empty } : key;

    private SquirixException ReportCommitOutcomeUnknown(Exception cause, object? scope)
    {
        StorageLog.DurableMutationOutcomeUnknown(_logger, cause, scope);
        return ServerOpContract.CommitOutcomeUnknown();
    }
}
