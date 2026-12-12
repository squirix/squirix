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
    private SortedList<ulong, (ReplicaTargetStageRecord Record, string? ChunkDigest, int Bytes)>? _suffix;
    private ulong _baselineIndex;
    private ImmutableSortedDictionary<int, ReplicaTargetStageState> _projected = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
    private ImmutableSortedDictionary<int, ReplicaTargetStageState> _projectedPrecopies = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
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
        var digest = record.CarriesChunk ? ReplicaTargetStageDigest.Hash(record.Payload.Span) : null;
        _suffix[index] = (record with { Payload = default }, digest, record.Payload.Length);
        if (index <= _projectedIndex)
            ResetProjection();
    }

    internal ImmutableSortedDictionary<int, ReplicaTargetStageState> At(ulong index) => Project(index).Final;

    internal ImmutableSortedDictionary<int, ReplicaTargetStageState> PrecopiesAt(ulong index) => Project(index).Precopies;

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
        var (final, precopies) = Project(index);
        return HasPin(final, index) || HasPin(precopies, index);
    }

    private static (ImmutableSortedDictionary<int, ReplicaTargetStageState> Final, ImmutableSortedDictionary<int, ReplicaTargetStageState> Precopies)
        ApplyRecord(
            ImmutableSortedDictionary<int, ReplicaTargetStageState> state,
            ImmutableSortedDictionary<int, ReplicaTargetStageState> precopies,
            ReplicaTargetStageRecord record,
            string? digest,
            int bytes)
    {
        if (record.IsPrecopy)
            return (state, ApplyPrecopy(state, precopies, record, digest, bytes));

        var slot = record.Intent.Slot;
        _ = state.TryGetValue(slot, out var previous);
        if (Apply(previous, record, digest) is not { } next || next == previous)
            return (state, precopies);

        state = state.SetItem(slot, next);
        if (next.IsTerminal && precopies.TryGetValue(slot, out var precopy) && precopy.Intent == record.Intent)
            precopies = precopies.Remove(slot);

        return (state, precopies);
    }

    private static bool HasPin(ImmutableSortedDictionary<int, ReplicaTargetStageState> stages, ulong index)
    {
        foreach (var stage in stages.Values)
        {
            if (stage.Pins(index))
                return true;
        }

        return false;
    }

    private static ImmutableSortedDictionary<int, ReplicaTargetStageState> ApplyPrecopy(
        ImmutableSortedDictionary<int, ReplicaTargetStageState> final,
        ImmutableSortedDictionary<int, ReplicaTargetStageState> precopies,
        ReplicaTargetStageRecord record,
        string? digest,
        int bytes)
    {
        var slot = record.Intent.Slot;
        _ = precopies.TryGetValue(slot, out var current);
        if (current != null && !HandoffPrecopy.WithinRetention(current.FirstIndex, record.Position.Index))
        {
            precopies = precopies.Remove(slot);
            current = null;
        }

        if (record.Action == ReplicaTargetStageAction.BeginPrecopy)
        {
            // The provisional generation cannot replace a live or newer generation.
            if (current != null || (final.TryGetValue(slot, out var terminal) && (!terminal.IsTerminal || Rejects(terminal, record))))
                return precopies;

            var initial = new ReplicaTargetStageState(record.Intent, record.SourceFreeze, record.Position.Index, record.Position, 0, ReplicaTargetStageDigest.Empty);
            return precopies.Add(slot, initial with { IsPrecopy = true });
        }

        if (current == null || bytes > HandoffPrecopy.MaximumBytes - current.PrecopyBytes ||
            (record.CarriesChunk && current.ChunkCount >= HandoffPrecopy.MaximumChunks))
            return precopies;

        var action = record.Action == ReplicaTargetStageAction.PrecopyChunk ? ReplicaTargetStageAction.Chunk : ReplicaTargetStageAction.Seal;
        var next = Apply(current, record with { Action = action }, digest);
        return next == null || next == current ? precopies : precopies.SetItem(slot, next with { PrecopyBytes = current.PrecopyBytes + bytes });
    }

    private static ImmutableSortedDictionary<int, ReplicaTargetStageState> LivePrecopies(
        ImmutableSortedDictionary<int, ReplicaTargetStageState> precopies, ulong index)
    {
        var live = precopies;
        foreach (var pair in precopies)
        {
            if (!HandoffPrecopy.WithinRetention(pair.Value.FirstIndex, index))
                live = live.Remove(pair.Key);
        }

        return live;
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
                PrecopyDigests = current.IsPrecopy ? current.PrecopyDigests.Add(chunkDigest) : current.PrecopyDigests,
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

    private (ImmutableSortedDictionary<int, ReplicaTargetStageState> Final, ImmutableSortedDictionary<int, ReplicaTargetStageState> Precopies)
        Project(ulong index)
    {
        var advances = index >= _projectedIndex;
        var state = advances ? _projected : _baseline;
        var precopies = advances ? _projectedPrecopies : ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
        var offset = advances ? _projectedCount : 0;
        if (_suffix is { } suffix)
        {
            for (; offset < suffix.Count && suffix.Keys[offset] <= index; offset++)
            {
                var (record, digest, bytes) = suffix.Values[offset];
                (state, precopies) = ApplyRecord(state, precopies, record, digest, bytes);
            }
        }

        precopies = LivePrecopies(precopies, index);
        if (advances)
        {
            _projected = state;
            _projectedPrecopies = precopies;
            _projectedIndex = index;
            _projectedCount = offset;
        }

        return (state, precopies);
    }

    private void ResetProjection()
    {
        _projected = _baseline;
        _projectedPrecopies = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
        _projectedIndex = _baselineIndex;
        _projectedCount = 0;
    }
}
