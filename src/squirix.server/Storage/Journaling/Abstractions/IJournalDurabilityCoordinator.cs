using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Durability flush and pending in-memory apply coordination for journal-backed mutations.</summary>
internal interface IJournalDurabilityCoordinator
{
    QuiescenceGate InFlightApplyGate { get; }

    /// <summary>Pauses admission and waits for outstanding WAL syncs and memory applies.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes after the durability fence or faults on pipeline failure.</returns>
    ValueTask AwaitDurabilityCommitAsync(CancellationToken cancellationToken);

    void FailJournalPipeline(Exception reason);
}
