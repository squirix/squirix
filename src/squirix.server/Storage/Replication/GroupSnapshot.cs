using System;
using System.Collections.Generic;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Replication;

/// <summary>Durable snapshot of one replica group's committed state.</summary>
/// <param name="GroupId">The replica group identifier.</param>
/// <param name="TopologyFingerprint">The topology fingerprint the group was created under.</param>
/// <param name="ConfigurationGeneration">The configuration generation of the group.</param>
/// <param name="LastIncludedTerm">The term of the entry at <paramref name="LastIncludedIndex" />.</param>
/// <param name="LastIncludedIndex">The highest committed journal index covered by this snapshot.</param>
/// <param name="CommitIndex">The durable commit index carried by the snapshot.</param>
/// <param name="CommittedOutcomes">The committed idempotency outcomes carried by the snapshot.</param>
/// <param name="CapturedUtc">
/// When <paramref name="CommittedOutcomes" /> were captured, on the clock that stamped their resolution times; the age of an outcome
/// is this time minus its resolution time, so a restoring node never compares its own clock with the capturing node's.
/// </param>
[Immutable]
internal readonly record struct GroupSnapshot(
    string GroupId,
    ReadOnlyMemory<byte> TopologyFingerprint,
    ulong ConfigurationGeneration,
    ulong LastIncludedTerm,
    ulong LastIncludedIndex,
    ulong CommitIndex,
    IReadOnlyList<GroupIdempotencyRecord> CommittedOutcomes,
    DateTime CapturedUtc)
{
    /// <summary>Gets the latest voting configuration at or below the snapshot boundary, when present.</summary>
    internal ReplicaVotingRecord? VotingConfiguration { get; init; }

    internal ReadOnlyMemory<byte> RangeImage { get; init; }

    internal ReadOnlyMemory<byte> OperationFloorImage { get; init; }

    internal ReadOnlyMemory<byte> SourceFenceImage { get; init; }

    internal ReadOnlyMemory<byte> TargetStageImage { get; init; }

    internal ReadOnlyMemory<byte> CatalogImage { get; init; }

    /// <summary>Gets or initializes local WAL positions stored in the snapshot pointer, outside the transferable image.</summary>
    internal (ulong Generation, long Offset, long RewrittenOffset, long RewrittenBoundary, ulong RewrittenGeneration) WalPosition { get; init; }
}
