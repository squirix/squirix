using System;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Snapshot barrier and two-phase snapshot cut coordination.</summary>
internal interface IJournalSnapshotBarrier
{
    /// <summary>
    /// Runs a two-phase snapshot cut. Under the mutation gate: flush the journal, record the flush sequence, and invoke
    /// <paramref name="captureUnderBarrier" /> to capture a consistent in-memory view.
    /// The mutation gate is released before <paramref name="buildOutsideBarrier" /> so snapshot serialization and I/O
    /// do not stall durable memory applies.
    /// </summary>
    /// <typeparam name="TState">Caller-owned state passed to both phases.</typeparam>
    /// <typeparam name="TBarrier">Captured view produced under the mutation gate.</typeparam>
    /// <typeparam name="TResult">Final snapshot cut result.</typeparam>
    /// <param name="state">Caller-owned state.</param>
    /// <param name="captureUnderBarrier">Captures a consistent view while the mutation gate is held.</param>
    /// <param name="buildOutsideBarrier">Serializes and publishes the snapshot after the mutation gate is released.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The build phase result.</returns>
    ValueTask<TResult> ExecuteSnapshotCutAsync<TState, TBarrier, TResult>(
        TState state,
        [RequireStaticDelegate] Func<TState, ulong, CancellationToken, ValueTask<TBarrier>> captureUnderBarrier,
        [RequireStaticDelegate] Func<TState, ulong, TBarrier, CancellationToken, ValueTask<TResult>> buildOutsideBarrier,
        CancellationToken cancellationToken);

    /// <summary>Orders a single durable mutation through ring publication. Its key and in-flight slot cover the subsequent write acknowledgment.</summary>
    /// <typeparam name="TState">State supplied to the mutation.</typeparam>
    /// <typeparam name="TResult">Result of the prepare phase.</typeparam>
    /// <param name="state">The mutation state.</param>
    /// <param name="action">Prepares and appends a single frame.</param>
    /// <param name="cancellationToken">Cancels admission.</param>
    /// <returns>The result after the append completes.</returns>
    ValueTask<TResult> ExecuteAppendBarrierAsync<TState, TResult>(
        TState state,
        [RequireStaticDelegate] Func<TState, JournalAppendContext, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken) => ExecuteUnderSnapshotBarrierAsync(
        (state, action),
        static (args, ownership, ct) => args.action(args.state, ownership, ct),
        cancellationToken);

    ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TResult>(
        [RequireStaticDelegate] Func<AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken);

    ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TState, TResult>(
        TState state,
        [RequireStaticDelegate] Func<TState, AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken);

    /// <summary>
    /// Runs <paramref name="action" /> while the mutation gate is held, ensuring the enqueued journal work item is
    /// ordered against a snapshot cut. Use this for appending that must not race a
    /// segment roll or publish, such as idempotency-outcome frames.
    /// </summary>
    /// <typeparam name="TState">Caller-owned state passed to the action.</typeparam>
    /// <param name="state">Caller-owned state.</param>
    /// <param name="action">
    /// Action executed under the mutation gate; it receives the <see cref="AsyncLockOwnership" /> that its cache mutation
    /// appends must pass, valid only until the action completes.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A <see cref="ValueTask" /> that completes when the action has executed under the gate.</returns>
    ValueTask ExecuteUnderSnapshotBarrierAsync<TState>(
        TState state,
        [RequireStaticDelegate] Func<TState, AsyncLockOwnership, CancellationToken, ValueTask> action,
        CancellationToken cancellationToken);
}
