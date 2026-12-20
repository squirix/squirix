using System;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Replication;

/// <summary>Describes the compacted base entry that precedes the retained follower log entries.</summary>
/// <param name="LastIncludedIndex">The highest log index covered by the installed snapshot.</param>
/// <param name="LastIncludedTerm">The term of the entry at <paramref name="LastIncludedIndex" />.</param>
/// <param name="VotingConfiguration">The latest configuration at the compacted boundary.</param>
[Immutable]
internal sealed record SnapshotBaseline(ulong LastIncludedIndex, ulong LastIncludedTerm, ReplicaVotingRecord? VotingConfiguration = null)
{
    internal ReadOnlyMemory<byte> RangeImage { get; init; }

    internal ImmutableArray<ReplicaSourceHandoffSlot> SourceFences { get; init; } = [];

    internal ImmutableSortedDictionary<int, ReplicaTargetStageState> TerminalTargetStages { get; init; } = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;

    internal static SnapshotBaseline From(in GroupSnapshot snapshot)
    {
        ImmutableArray<ReplicaSourceHandoffSlot> fences = [];
        var invalid = !snapshot.SourceFenceImage.IsEmpty &&
                      !ReplicaSourceHandoffCodec.TryUnpack(snapshot.SourceFenceImage.Span, snapshot.GroupId, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, out fences);
        var stages = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
        var invalidStage = !snapshot.TargetStageImage.IsEmpty &&
                           !ReplicaTargetStageCheckpoint.TryUnpack(snapshot.TargetStageImage.Span, snapshot.GroupId, snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, out stages);
        return invalid || invalidStage
            ? throw new InvalidDataException("Group snapshot carries invalid handoff state.")
            : new SnapshotBaseline(snapshot.LastIncludedIndex, snapshot.LastIncludedTerm, snapshot.VotingConfiguration)
            {
                RangeImage = snapshot.RangeImage,
                SourceFences = fences,
                TerminalTargetStages = stages,
            };
    }
}
