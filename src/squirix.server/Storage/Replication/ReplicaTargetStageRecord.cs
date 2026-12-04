using System;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>A record of the one source attempt the target stores before activation.</summary>
/// <param name="Version">The record format version.</param>
/// <param name="ClusterId">The cluster owning this stage.</param>
/// <param name="Position">The exact target WAL position of the record.</param>
/// <param name="Action">The staging transition.</param>
/// <param name="Intent">The immutable authority grant and interval.</param>
/// <param name="SourceFreeze">The exact applied source freeze supplying the chunks.</param>
/// <param name="Sequence">The zero-based sequence of a chunk, or the total number of chunks at the seal.</param>
/// <param name="Payload">The raw contiguous bytes of a chunk.</param>
/// <param name="Digest">The lowercase hex digest expected when sealing.</param>
/// <param name="AbortIndex">The exact committed catalog abort, when aborting the attempt.</param>
[Immutable]
internal sealed record ReplicaTargetStageRecord(
    int Version,
    Guid ClusterId,
    HandoffLogPosition Position,
    ReplicaTargetStageAction Action,
    HandoffInterval Intent,
    HandoffLogPosition? SourceFreeze = null,
    int Sequence = 0,
    ReadOnlyMemory<byte> Payload = default,
    string? Digest = null,
    ulong AbortIndex = 0)
{
    internal const int CurrentVersion = 1;

    internal const int MaximumChunkBytes = 32 * 1024;

    internal bool HasShape() => Version == CurrentVersion && ClusterId != Guid.Empty && Position.IsValid() &&
        Intent?.IsValid() == true && Action switch
        {
            ReplicaTargetStageAction.Chunk => Sequence is >= 0 and < int.MaxValue && Payload.Length is > 0 and <= MaximumChunkBytes &&
                                             SourceFreeze?.IsValid() == true && Digest == null && AbortIndex == 0,
            ReplicaTargetStageAction.Seal => Sequence >= 0 && Payload.IsEmpty && SourceFreeze?.IsValid() == true && AbortIndex == 0 &&
                                            Digest is { Length: 64 } && HandoffBoundary.IsHex(Digest),
            ReplicaTargetStageAction.Abort => Sequence == 0 && Payload.IsEmpty && SourceFreeze == null && Digest == null && AbortIndex > Intent.AttemptIndex,
            _ => false,
        };
}
