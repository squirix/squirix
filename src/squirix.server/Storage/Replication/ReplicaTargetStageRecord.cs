using System;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>A record of the one frozen image the source exports and the target stores before activation.</summary>
/// <param name="Version">The record format version.</param>
/// <param name="ClusterId">The cluster owning this stage.</param>
/// <param name="Position">The exact target WAL position of the record.</param>
/// <param name="Action">The staging transition.</param>
/// <param name="Intent">The immutable authority grant and interval.</param>
/// <param name="SourceFreeze">The exact applied source freeze, or the pinned applied snapshot position for pre-copy records.</param>
/// <param name="Sequence">The zero-based sequence of a chunk, or the total number of chunks at the seal.</param>
/// <param name="Payload">The raw contiguous bytes of a chunk.</param>
/// <param name="Digest">The lowercase hex digest expected when sealing.</param>
/// <param name="AbortIndex">The exact committed catalog abort, when aborting the attempt.</param>
/// <param name="ActivationDecisionIndex">The committed catalog decision to activate this stage.</param>
/// <param name="SealedAt">The exact seal of the copy being activated or released.</param>
/// <param name="SourceImage">Whether the record belongs to the source's durable export.</param>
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
    ulong AbortIndex = 0,
    ulong ActivationDecisionIndex = 0,
    HandoffLogPosition? SealedAt = null,
    bool SourceImage = false)
{
    internal const int CurrentVersion = 1;

    internal const int MaximumChunkBytes = HandoffFields.ImageChunkBytes;

    internal bool IsPrecopy => Action is ReplicaTargetStageAction.BeginPrecopy or ReplicaTargetStageAction.PrecopyChunk or ReplicaTargetStageAction.PrecopySeal;

    internal bool CarriesChunk => Action is ReplicaTargetStageAction.Chunk or ReplicaTargetStageAction.PrecopyChunk;

    internal bool FinishesImage => Action is ReplicaTargetStageAction.Activate or ReplicaTargetStageAction.ReleaseSource;

    internal bool HasShape() => Version == CurrentVersion && ClusterId != Guid.Empty && Position.IsValid() &&
        Intent?.IsValid() == true && Action switch
        {
            _ when !FinishesImage && (ActivationDecisionIndex != 0 || SealedAt != null) => false,
            ReplicaTargetStageAction.BeginPrecopy => HasPrecopyAnchor(),
            ReplicaTargetStageAction.Chunk or ReplicaTargetStageAction.PrecopyChunk => Sequence is >= 0 and < int.MaxValue && Payload.Length is > 0 and <= MaximumChunkBytes &&
                                             SourceFreeze?.IsValid() == true && Digest == null && AbortIndex == 0,
            ReplicaTargetStageAction.Seal or ReplicaTargetStageAction.PrecopySeal => Sequence >= 0 && Payload.IsEmpty && SourceFreeze?.IsValid() == true && AbortIndex == 0 &&
                                            Digest is { Length: 64 } && HandoffBoundary.IsHex(Digest),
            ReplicaTargetStageAction.Abort => Sequence == 0 && Payload.IsEmpty && SourceFreeze == null && Digest == null && AbortIndex > Intent.AttemptIndex,
            ReplicaTargetStageAction.Activate when !SourceImage => HasManifest(),
            ReplicaTargetStageAction.ReleaseSource when SourceImage => HasManifest(),
            _ => false,
        };

    private bool HasPrecopyAnchor() =>
        SourceFreeze is { } anchor && anchor.IsValid() && Sequence == 0 && Payload.IsEmpty && Digest == null && AbortIndex == 0 &&
        (!SourceImage || (Position.Index - 1 == anchor.Index && Position.Term >= anchor.Term));

    private bool HasManifest() => Sequence >= 0 && Payload.IsEmpty && SourceFreeze?.IsValid() == true &&
        Digest is { Length: 64 } && HandoffBoundary.IsHex(Digest) && AbortIndex == 0 &&
        ActivationDecisionIndex > Intent.AttemptIndex && SealedAt is { } ready && ready.IsValid() && Position.Follows(in ready);
}
