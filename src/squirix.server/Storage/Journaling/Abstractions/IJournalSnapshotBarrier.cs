using System;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Snapshot barrier and two-phase snapshot cut coordination.</summary>
internal interface IJournalSnapshotBarrier
{
    /// <summary>
    /// Runs a two-phase snapshot cut. Pause admission, drain pending applies, record the applied prefix, and invoke
    /// <paramref name="captureUnderBarrier" /> to capture a consistent in-memory view.
    /// Admission resumes before <paramref name="buildOutsideBarrier" /> so snapshot serialization and I/O
    /// do not stall durable memory applies.
    /// </summary>
    /// <typeparam name="TState">Caller-owned state passed to both phases.</typeparam>
    /// <typeparam name="TBarrier">Captured view produced while admission is paused.</typeparam>
    /// <typeparam name="TResult">Final snapshot cut result.</typeparam>
    /// <param name="state">Caller-owned state.</param>
    /// <param name="captureUnderBarrier">Captures a consistent view while admission is paused.</param>
    /// <param name="buildOutsideBarrier">Serializes and publishes the snapshot after admission resumes.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The build phase result.</returns>
    ValueTask<TResult> ExecuteSnapshotCutAsync<TState, TBarrier, TResult>(
        TState state,
        [RequireStaticDelegate] Func<TState, ulong, CancellationToken, ValueTask<TBarrier>> captureUnderBarrier,
        [RequireStaticDelegate] Func<TState, ulong, TBarrier, CancellationToken, ValueTask<TResult>> buildOutsideBarrier,
        CancellationToken cancellationToken);
}
