using System.Collections.Immutable;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>The exact staged prefix, its manifest, and the WAL position that must remain available until activation or abort.</summary>
/// <param name="Intent">The only interval and attempt that can add more data to this stage.</param>
/// <param name="SourceFreeze">The source barrier all accepted chunks came from.</param>
/// <param name="FirstIndex">The first WAL position needed to recover the staged bytes, zero after abort.</param>
/// <param name="LastPosition">The exact last accepted target record.</param>
/// <param name="ChunkCount">The number of consecutive stored chunks.</param>
/// <param name="Digest">The order-sensitive SHA-256 digest of the staged chunks.</param>
/// <param name="Ready">The exact recoverable manifest position after a successful seal.</param>
/// <param name="AbortIndex">The committed catalog abort, zero unless retired by abort.</param>
/// <param name="ActivationDecisionIndex">The catalog decision of an accepted activation.</param>
[Immutable]
internal sealed record ReplicaTargetStageState(
    HandoffInterval Intent,
    HandoffLogPosition? SourceFreeze,
    ulong FirstIndex,
    HandoffLogPosition LastPosition,
    int ChunkCount,
    string Digest,
    HandoffLogPosition? Ready = null,
    ulong AbortIndex = 0,
    ulong ActivationDecisionIndex = 0)
{
    internal ImmutableList<ulong> ChunkIndexes { get; init; } = [];

    internal ImmutableList<string> PrecopyDigests { get; init; } = [];

    internal bool IsPrecopy { get; init; }

    internal int PrecopyBytes { get; init; }

    internal bool IsAborted => AbortIndex != 0;

    internal bool IsTerminal => IsAborted || ActivationDecisionIndex != 0;

    internal bool Pins(ulong index) => !IsTerminal && FirstIndex > 0 && FirstIndex <= index;

    internal bool AcceptsActivation(ReplicaTargetStageRecord record) =>
        !IsTerminal && Intent == record.Intent && Ready is { } ready && ready == record.SealedAt &&
        SourceFreeze == record.SourceFreeze && ChunkCount == record.Sequence && string.Equals(Digest, record.Digest, System.StringComparison.Ordinal);
}
