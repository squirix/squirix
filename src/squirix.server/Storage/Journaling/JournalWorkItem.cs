using System;
using System.Threading.Tasks;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Journaling;

[Immutable]
internal sealed record JournalWorkItem
{
    private JournalWorkItem(JournalWorkKind kind, TaskCompletionSource? ack, byte[]? frameBytes, int frameLength)
    {
        Kind = kind;
        Ack = ack;
        FrameBytes = frameBytes;
        FrameLength = frameLength;
    }

    /// <summary>Gets the ack resolved by the journal thread when this item's work completes or fails.</summary>
    internal TaskCompletionSource? Ack { get; }

    /// <summary>Gets the contiguous frame or, for a segmented put, its prefix and checksum.</summary>
    internal byte[]? FrameBytes { get; }

    /// <summary>Gets the total on-disk length, including the separately retained value.</summary>
    internal int FrameLength { get; }

    /// <summary>Gets the kind of journal work to perform on the journal thread.</summary>
    internal JournalWorkKind Kind { get; }

    /// <summary>Gets the immutable payload held by this work item through the last segment write.</summary>
    internal ReadOnlyMemory<byte> ValueTail { get; private init; }

    /// <summary>Creates an append item whose frame is staged into the write batch by the journal thread.</summary>
    /// <param name="frameBytes">Encoded frame buffer rented from <c language="csharp">ArrayPool&lt;byte&gt;</c>.</param>
    /// <param name="frameLength">Total on-disk length including the optional value tail.</param>
    /// <param name="ack">
    /// Optional ack resolving group-commit append completion. A plain append carries none: append admission already refused any frame
    /// the journal thread could reject for capacity, and the journal thread fails the pipeline if it ever rejects an append without an ack.
    /// </param>
    /// <param name="valueTail">Immutable bytes inserted before the checksum on a segmented write.</param>
    /// <returns>A new append work item for the journal ring.</returns>
    internal static JournalWorkItem Append(byte[] frameBytes, int frameLength, TaskCompletionSource? ack = null, ReadOnlyMemory<byte> valueTail = default) =>
        new(JournalWorkKind.Append, ack, frameBytes, frameLength) { ValueTail = valueTail };

    /// <summary>
    /// Creates a durability checkpoint item carrying <paramref name="ack" />. The ack rides the item's
    /// ring position, so the flush performed while processing this item covers every frame enqueued
    /// before it; only this ack is resolved when processing completes.
    /// </summary>
    /// <param name="ack">Ack resolved when this checkpoint has been processed. Required.</param>
    /// <returns>A new durability checkpoint work item for the journal ring.</returns>
    internal static JournalWorkItem DurabilityCheckpoint(TaskCompletionSource ack)
    {
        ArgumentNullException.ThrowIfNull(ack);
        return new JournalWorkItem(JournalWorkKind.DurabilityCheckpoint, ack, null, 0);
    }

    /// <summary>Creates a shutdown item that flushes staged frames and stops the journal thread.</summary>
    /// <returns>A new shutdown work item for the journal ring.</returns>
    internal static JournalWorkItem Shutdown() => new(JournalWorkKind.Shutdown, null, null, 0);
}
