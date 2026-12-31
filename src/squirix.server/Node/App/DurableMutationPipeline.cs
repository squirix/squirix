using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling.Ready;

namespace Squirix.Server.Node.App;

/// <summary>Append + apply stages for a durable mutation, with a single packed state bag.</summary>
/// <typeparam name="TState">Caller-owned state passed to append and apply delegates.</typeparam>
/// <typeparam name="TResult">Mutation result type.</typeparam>
[Immutable]
internal readonly record struct DurableMutationPipeline<TState, TResult>
{
    internal DurableMutationPipeline(
        TState state,
        Action<TState, WalReservation> appendJournal,
        Func<TState, CancellationToken, ValueTask<TResult>> applyMemory,
        Action<TState, TResult>? afterApply = null,
        int? entryBound = null,
        CapacityClaim? capacity = null)
    {
        Capacity = capacity;
        EntryBound = entryBound;
        State = state;
        AppendJournal = appendJournal;
        ApplyMemory = applyMemory;
        AfterApply = afterApply;
    }

    /// <summary>
    /// Gets the optional phase that runs right after the memory apply succeeded, with its actual result, never when the apply failed. It runs while the apply slot is still held; a failure it throws propagates to the caller.
    /// </summary>
    internal Action<TState, TResult>? AfterApply { get; }

    /// <summary>Gets the stage that publishes the final effect into the reserved WAL slot.</summary>
    internal Action<TState, WalReservation> AppendJournal { get; }

    internal Func<TState, CancellationToken, ValueTask<TResult>> ApplyMemory { get; }

    internal CapacityClaim? Capacity { get; }

    internal int? EntryBound { get; }

    internal TState State { get; }
}
