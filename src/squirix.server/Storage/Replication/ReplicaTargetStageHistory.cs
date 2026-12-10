using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>Reconstructs committed target stages while keeping their full bytes in the retained WAL.</summary>
/// <remarks>All access is serialized by the follower log gate. A closed snapshot retains terminal attempts and may not omit a live stage.</remarks>
internal sealed class ReplicaTargetStageHistory
{
    private ImmutableSortedDictionary<int, ReplicaTargetStageState> _baseline = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
    private SortedList<ulong, (ReplicaTargetStageRecord Record, string? ChunkDigest)>? _suffix;
    private ulong _baselineIndex;
    private ImmutableSortedDictionary<int, ReplicaTargetStageState> _projected = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
    private ulong _projectedIndex;
    private int _projectedCount;

    internal static bool AcceptsSeal(ReplicaTargetStageState? previous, ReplicaTargetStageRecord seal) =>
        Apply(previous, seal, null)?.Ready == seal.Position;

    internal void RestoreBaseline(SnapshotBaseline baseline)
    {
        if (_suffix is { } suffix)
        {
            while (suffix.Count > 0 && suffix.Keys[0] <= baseline.LastIncludedIndex)
                suffix.RemoveAt(0);
        }

        _baselineIndex = baseline.LastIncludedIndex;
        _baseline = baseline.TerminalTargetStages;
        ResetProjection();
    }

    internal void ClearSuffix()
    {
        _suffix?.Clear();
        ResetProjection();
    }

    internal void RemoveAbove(ulong index)
    {
        if (_suffix is { } suffix)
        {
            while (suffix.Count > 0 && suffix.Keys[^1] > index)
                suffix.RemoveAt(suffix.Count - 1);
        }

        if (index < _projectedIndex)
            ResetProjection();
    }

    internal void Record(ulong index, ulong term, ReadOnlySpan<byte> payload)
    {
        if (index <= _baselineIndex || !ReplicaTargetStageCodec.HasMarker(payload))
            return;

        if (!ReplicaTargetStageCodec.TryDecode(payload, index, term, out var record))
            throw new InvalidDataException("Invalid target staging record in the follower WAL.");

        _suffix ??= [];
        var digest = record.Action == ReplicaTargetStageAction.Chunk ? ReplicaTargetStageDigest.Hash(record.Payload.Span) : null;
        _suffix[index] = (record with { Payload = default }, digest);
        if (index <= _projectedIndex)
            ResetProjection();
    }

    internal ImmutableSortedDictionary<int, ReplicaTargetStageState> At(ulong index)
    {
        var advances = index >= _projectedIndex;
        var state = advances ? _projected : _baseline;
        var offset = advances ? _projectedCount : 0;
        if (_suffix is { } suffix)
        {
            for (; offset < suffix.Count && suffix.Keys[offset] <= index; offset++)
            {
                var (record, digest) = suffix.Values[offset];
                var slot = record.Intent.Slot;
                _ = state.TryGetValue(slot, out var previous);
                if (Apply(previous, record, digest) is { } next && next != previous)
                    state = state.SetItem(slot, next);
            }
        }

        if (advances)
        {
            _projected = state;
            _projectedIndex = index;
            _projectedCount = offset;
        }

        return state;
    }

    internal ImmutableArray<(HandoffLogPosition Position, ReplicaTargetStageState Stage)> AppliedActivations(ulong appliedIndex)
    {
        if (_suffix is not { } suffix)
            return [];

        var activations = ImmutableArray.CreateBuilder<(HandoffLogPosition, ReplicaTargetStageState)>();
        for (var i = suffix.Count - 1; i >= 0; i--)
        {
            var record = suffix.Values[i].Record;
            if (record.Action != ReplicaTargetStageAction.Activate || record.Position.Index > appliedIndex)
                continue;

            var preceding = At(record.Position.Index - 1);
            if (preceding.TryGetValue(record.Intent.Slot, out var stage) && stage.AcceptsActivation(record))
                activations.Add((record.Position, stage));
        }

        return activations.ToImmutable();
    }

    internal bool Pins(ulong index)
    {
        foreach (var stage in At(index).Values)
        {
            if (stage.Pins(index))
                return true;
        }

        return false;
    }

    private static ReplicaTargetStageState? Apply(ReplicaTargetStageState? previous, ReplicaTargetStageRecord record, string? chunkDigest)
    {
        if (previous != null && Rejects(previous, record))
            return previous;

        var current = previous?.Intent == record.Intent ? previous : null;
        if (record.Action == ReplicaTargetStageAction.Abort)
            return Aborted(record);

        if (record.FinishesImage)
            return Finish(current, record) ?? previous;

        if (current == null && record.Sequence != 0)
            return previous;

        current ??= new ReplicaTargetStageState(record.Intent, record.SourceFreeze, record.Position.Index, default, 0, ReplicaTargetStageDigest.Empty);
        return record.Action switch
        {
            _ when current.SourceFreeze != record.SourceFreeze || current.Ready != null || record.Sequence != current.ChunkCount => previous,
            ReplicaTargetStageAction.Chunk when chunkDigest != null => current with
            {
                ChunkCount = current.ChunkCount + 1,
                ChunkIndexes = current.ChunkIndexes.Add(record.Position.Index),
                Digest = ReplicaTargetStageDigest.Extend(current.Digest, chunkDigest),
                LastPosition = record.Position,
            },
            ReplicaTargetStageAction.Seal when string.Equals(current.Digest, record.Digest, StringComparison.Ordinal) =>
                current with { Ready = record.Position, LastPosition = record.Position },
            _ => previous,
        };
    }

    private static bool Rejects(ReplicaTargetStageState previous, ReplicaTargetStageRecord record)
    {
        var incoming = record.Intent;
        return incoming.Epoch < previous.Intent.Epoch || !record.Position.Follows(previous.LastPosition) ||
               (incoming == previous.Intent ? previous.IsTerminal : !previous.IsTerminal || incoming.AttemptIndex <= previous.Intent.AttemptIndex);
    }

    private static ReplicaTargetStageState? Finish(ReplicaTargetStageState? current, ReplicaTargetStageRecord record) =>
        current?.AcceptsActivation(record) == true
            ? current with { FirstIndex = 0, LastPosition = record.Position, ActivationDecisionIndex = record.ActivationDecisionIndex, ChunkIndexes = [] }
            : null;

    private static ReplicaTargetStageState Aborted(ReplicaTargetStageRecord record) =>
        new(record.Intent, null, 0, record.Position, 0, ReplicaTargetStageDigest.Empty, null, record.AbortIndex);

    private void ResetProjection()
    {
        _projected = _baseline;
        _projectedIndex = _baselineIndex;
        _projectedCount = 0;
    }
}
