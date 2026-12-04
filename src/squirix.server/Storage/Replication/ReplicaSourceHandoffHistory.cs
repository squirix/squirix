using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.Storage.Replication;

/// <summary>Provides the exact source fences at an applied, committed or compacted log index.</summary>
/// <remarks>The caller holds the owning follower log gate.</remarks>
internal sealed class ReplicaSourceHandoffHistory
{
    private SortedList<ulong, ReplicaSourceHandoffRecord>? _suffix;
    private ImmutableArray<ReplicaSourceHandoffSlot> _baseline = [];
    private ulong _baselineIndex;

    internal void RestoreBaseline(SnapshotBaseline baseline)
    {
        if (_suffix is { } suffix)
        {
            while (suffix.Count > 0 && suffix.Keys[0] <= baseline.LastIncludedIndex)
                suffix.RemoveAt(0);
        }

        _baselineIndex = baseline.LastIncludedIndex;
        _baseline = baseline.SourceFences;
    }

    internal void ClearSuffix() => _suffix?.Clear();

    internal void RemoveAbove(ulong index)
    {
        if (_suffix is { } suffix)
        {
            while (suffix.Count > 0 && suffix.Keys[^1] > index)
                suffix.RemoveAt(suffix.Count - 1);
        }
    }

    internal void Record(ulong index, ulong term, ReadOnlySpan<byte> payload)
    {
        if (index <= _baselineIndex || !ReplicaSourceHandoffCodec.HasMarker(payload))
            return;

        if (!ReplicaSourceHandoffCodec.TryDecode(payload, index, term, out var record))
            throw new InvalidDataException("Invalid source handoff record in the follower WAL.");

        _suffix ??= [];
        _suffix[index] = record;
    }

    internal ImmutableArray<ReplicaSourceHandoffRecord> RetiredBetween(ulong appliedIndex, ulong commitIndex)
    {
        if (_suffix is not { } suffix)
            return [];

        var state = _baseline;
        ImmutableArray<ReplicaSourceHandoffRecord>.Builder? retired = null;
        for (var offset = 0; offset < suffix.Count && suffix.Keys[offset] <= commitIndex; offset++)
        {
            var record = suffix.Values[offset];
            var next = ReplicaSourceHandoffState.Apply(state, record);
            if (record.Position.Index > appliedIndex && record.Action == ReplicaSourceHandoffAction.Retire && !state.Equals(next))
                (retired ??= ImmutableArray.CreateBuilder<ReplicaSourceHandoffRecord>()).Add(record);

            state = next;
        }

        return retired?.DrainToImmutable() ?? [];
    }

    internal ImmutableArray<ReplicaSourceHandoffSlot> At(ulong index)
    {
        var state = _baseline;
        if (_suffix is { } suffix)
        {
            for (var offset = 0; offset < suffix.Count && suffix.Keys[offset] <= index; offset++)
                state = ReplicaSourceHandoffState.Apply(state, suffix.Values[offset]);
        }

        return state;
    }
}
