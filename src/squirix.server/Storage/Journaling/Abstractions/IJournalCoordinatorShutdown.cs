using System;
using System.Threading.Tasks;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>
/// Stops a journal coordinator explicitly, before disposal, so a failure to drain and make its frames durable reaches the caller instead of
/// being lost in a disposal that must not throw.
/// </summary>
internal interface IJournalCoordinatorShutdown
{
    /// <summary>
    /// Refuses new work, drains and makes durable every frame already accepted, and releases the journal thread and its resources, within
    /// the configured shutdown budget.
    /// </summary>
    /// <returns>A task that completes when the journal is stopped.</returns>
    /// <remarks>
    /// A timeout keeps admission closed and releases pending callers with an unknown commit outcome.
    /// The writer can still drain accepted records. A subsequent stop waits for the same writer and pending applies.
    /// A latched storage failure remains observable on subsequent calls.
    /// </remarks>
    /// <exception cref="TimeoutException">A stop stage did not finish in time; the journal thread and its resources stay open (not terminal).</exception>
    /// <exception cref="System.IO.IOException">
    /// The final write or flush failed, or accepted frames were abandoned without being written (terminal); acknowledged frames may not be durable.
    /// </exception>
    /// <exception cref="InvalidOperationException">The journal thread latched this failure (terminal); acknowledged frames may not be durable.</exception>
    /// <exception cref="ObjectDisposedException">The journal thread latched this failure for a reason other than a refused shutdown step (terminal).</exception>
    ValueTask StopAsync();
}
