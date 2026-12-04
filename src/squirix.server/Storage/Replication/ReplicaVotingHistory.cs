using System;
using System.Collections.Generic;
using System.IO;

namespace Squirix.Server.Storage.Replication;

/// <summary>Retains effective membership across the compacted baseline and durable log suffix.</summary>
/// <remarks>Every call is protected by the owning follower log gate.</remarks>
internal sealed class ReplicaVotingHistory
{
    private readonly string? _localNodeId;
    private SortedList<ulong, ReplicaVotingRecord>? _records;

    internal ReplicaVotingHistory(string? localNodeId)
    {
        _localNodeId = localNodeId;
    }

    internal SnapshotBaseline Baseline { get; private set; } = new(0, 0);

    internal void RestoreBaseline(SnapshotBaseline baseline)
    {
        if (_records is { } entries)
        {
            while (entries.Count > 0 && entries.Keys[0] <= baseline.LastIncludedIndex)
                entries.RemoveAt(0);
        }

        Baseline = baseline;
    }

    internal void ClearSuffix() => _records?.Clear();

    internal void RemoveAbove(ulong index)
    {
        if (_records is { } entries)
        {
            while (entries.Count > 0 && entries.Keys[^1] > index)
                entries.RemoveAt(entries.Count - 1);
        }
    }

    internal void Record(ulong index, ulong term, ReadOnlySpan<byte> payload)
    {
        if (!ReplicaVotingRecordCodec.HasMarker(payload) || index <= Baseline.LastIncludedIndex)
            return;

        if (!ReplicaVotingRecordCodec.TryDecode(payload, out var record) || record.Index != index || record.Term != term)
            throw new InvalidDataException("Voting configuration disagrees with its durable log position.");

        if (!record.Follows(At(index - 1), ulong.MaxValue))
            throw new InvalidDataException("Voting configuration does not follow its durable predecessor.");

        _records ??= [];
        _records[index] = record;
    }

    internal bool RefusesLocalVote(ulong index) =>
        At(index) is { } configuration && (_localNodeId == null || !configuration.CanVote(_localNodeId));

    internal bool ConflictsWith(ReplicaVotingRecord proposed, ulong commitIndex) =>
        At(proposed.Index) is { } known && known.Index == proposed.Index &&
        (known.Term == proposed.Term || proposed.Index <= commitIndex) && !known.SameConfiguration(proposed);

    internal ReplicaVotingRecord? At(ulong index)
    {
        if (_records is { } entries)
        {
            for (var position = entries.Count - 1; position >= 0; position--)
            {
                if (entries.Keys[position] <= index)
                    return entries.Values[position];
            }
        }

        return index >= Baseline.LastIncludedIndex ? Baseline.VotingConfiguration : null;
    }
}
