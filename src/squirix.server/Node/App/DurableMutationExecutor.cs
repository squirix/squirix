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
    private readonly CapacityReservations? _capacity;

    internal DurableMutationExecutor(IJournalCoordinator journal, IServerLogger<DurableMutationExecutor> logger, bool reserveCapacity = false)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(logger);
        _journal = journal;
        _logger = logger;
        _capacity = reserveCapacity ? new CapacityReservations() : null;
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

        return ExecuteKeyedAsync(conflictKey, precondition, pipeline, replicaApply, scope, group, cancellationToken);
    }

    internal async ValueTask<TResult> ReadUnderMutationLockAsync<TState, TResult>(
        CacheKey key,
        TState state,
        Func<TState, CacheKey, CancellationToken, ValueTask<TResult>> read,
        CancellationToken cancellationToken)
    {
        // A read must not observe the old deadline crossing while a replacement waits for its durable flush.
        using var lease = await (_capacity?.Domains ?? _keyLocks).LockAsync(key, cancellationToken).ConfigureAwait(false);
        _capacity?.CheckReadable(key);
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
        var acquisition = _keyLocks.LockAsync(conflictKey, cancellationToken, group);
        group?.Queued();
        using var keyLease = await acquisition.ConfigureAwait(false);
        if (keyLease.Owner == null)
            return await group!.Completion.WaitAsync(CancellationToken.None).ConfigureAwait(false);

        var claim = pipeline.Capacity;
        try
        {
            if (claim != null)
                await _capacity!.AcquireAsync(conflictKey, claim, admissionToken).ConfigureAwait(false);

            var bound = group == null ? pipeline.EntryBound : group.EntryBound;
            var reservation = await Wal.ReserveAsync(conflictKey, bound, _capacity != null, order?.Lane, admissionToken).ConfigureAwait(false);
            reservation.ApplyPredecessor = order?.Predecessor;
            return await ExecuteReservedAsync(conflictKey, reservation, precondition, pipeline, replicaApply, scope).ConfigureAwait(false);
        }
        finally
        {
            claim?.Release();
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<TResult> ExecuteReservedAsync<TState, TResult>(
        CacheKey key,
        WalReservation reservation,
        Func<TState, CancellationToken, ValueTask<DurableMutationCondition<TResult>>> precondition,
        DurableMutationPipeline<TState, TResult> pipeline,
        bool replicaApply,
        object? scope)
    {
        // The conflict lease keeps the decision stable. Pending growth covers both encoding and durable apply.
        DurableMutationCondition<TResult> decision = default;
        try
        {
            decision = await precondition(pipeline.State, CancellationToken.None).ConfigureAwait(false);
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
            decision.Growth.Release();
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
            _capacity?.Quarantine(key, pipeline.Capacity?.Victim);
            throw ReportCommitOutcomeUnknown(error, scope);
        }
        catch (Exception error)
        {
            reservation.TraceScope?.SetError();
            _capacity?.Quarantine(key, pipeline.Capacity?.Victim);
            _journal.FailJournalPipeline(error);
            throw;
        }
        finally
        {
            decision.Growth.Release();
            reservation.TraceScope?.Dispose();
        }
    }

    private SquirixException ReportCommitOutcomeUnknown(Exception cause, object? scope)
    {
        StorageLog.DurableMutationOutcomeUnknown(_logger, cause, scope);
        return ServerOpContract.CommitOutcomeUnknown();
    }
}
