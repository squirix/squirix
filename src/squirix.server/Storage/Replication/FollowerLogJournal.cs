using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Replication;

/// <summary>
/// Paired in-memory journal state of one replica group: the entry payloads, their durable frame offsets, and
/// the snapshot baseline. Owns every paired mutation of the two indexes so no coordinator can desynchronize them.
/// </summary>
/// <remarks>
/// Callers hold the owning log's gate; the journal performs no synchronization of its own. All mutations happen
/// only through the mutator methods below.
/// </remarks>
[Immutable]
internal sealed class FollowerLogJournal : IDisposable
{
    private readonly SortedDictionary<ulong, FollowerLogEntry> _entries = [];
    private readonly SortedDictionary<ulong, (long Offset, ulong Term)> _entryOffsets = [];

    internal FollowerLogJournal(FollowerLogPaths paths, GroupSnapshotStore snapshot, GroupMetadataStore metadata, string? localNodeId = null)
    {
        Voting = new ReplicaVotingHistory(localNodeId);
        Paths = paths;
        Snapshot = snapshot;
        Metadata = metadata;
        Entries = new ReadOnlyDictionary<ulong, FollowerLogEntry>(_entries);
        EntryOffsets = new ReadOnlyDictionary<ulong, (long Offset, ulong Term)>(_entryOffsets);
    }

    internal IReadOnlyDictionary<ulong, FollowerLogEntry> Entries { get; }

    internal IReadOnlyDictionary<ulong, (long Offset, ulong Term)> EntryOffsets { get; }

    /// <summary>Gets the store of the durable group metadata; owned by the log, which disposes it.</summary>
    internal GroupMetadataStore Metadata { get; }

    internal FollowerLogPaths Paths { get; }

    /// <summary>Gets or sets the snapshot and copy task that own the standby slot under the log gate.</summary>
    internal (Guid Snapshot, Task? Copy) PreparedWal { get; set; }

    /// <summary>Gets the standby preparation shutdown signal, owned by the journal.</summary>
    internal CancellationTokenSource WalShutdown { get; } = new();

    internal IFollowerLogSnapshotStore Snapshot { get; }

    internal Guid? RangeCluster { get; init; }

    internal Func<ulong, ReadOnlyMemory<byte>>? RangeCapture;

    /// <summary>Gets the generation of the active group log file; 0 before a log exists.</summary>
    internal ulong LogGeneration { get; private set; }

    /// <summary>Gets the path of the active group log file.</summary>
    internal string LogPath => Paths.GetLogSlotPath(LogSlot);

    /// <summary>Gets the slot index of the active group log file.</summary>
    internal int LogSlot { get; private set; }

    internal (ulong Generation, long Offset, long RewrittenOffset, long RewrittenBoundary, ulong RewrittenGeneration) SnapshotWalPosition { get; set; }

    internal SnapshotBaseline SnapshotBaseline => Voting.Baseline;

    internal ReplicaVotingHistory Voting { get; }

    internal ReplicaSourceHandoffHistory SourceHandoff { get; } = new();

    internal ReplicaTargetStageHistory TargetStages { get; } = new();

    public void Dispose() => WalShutdown.Dispose();

    /// <summary>Enumerates retained committed frame locations newest first without preparing unvisited locations.</summary>
    /// <param name="commitIndex">The durable committed boundary.</param>
    /// <param name="maxCount">The maximum number of frame locations to yield.</param>
    /// <returns>The retained committed locations in descending index order.</returns>
    /// <remarks>The caller holds the log gate throughout enumeration and frame reads.</remarks>
    /// <exception cref="System.IO.InvalidDataException">A committed index inside the retained range has no frame.</exception>
    internal IEnumerable<(ulong LogIndex, long Offset)> RecentCommittedFrames(ulong commitIndex, int maxCount)
    {
        var index = commitIndex;
        for (var remaining = maxCount; remaining > 0 && index > SnapshotBaseline.LastIncludedIndex; remaining--, index--)
        {
            if (!_entryOffsets.TryGetValue(index, out var location))
                throw new System.IO.InvalidDataException($"Committed group log index {index} has no retained frame.");

            yield return (index, location.Offset);
        }
    }

    internal void AddEntry(in FollowerLogEntry entry, long offset, ulong term)
    {
        // Callers hold _gate; the entry and its offset are written as one paired mutation.
        AddEntryOffset(entry.LogIndex, offset, term, entry.PayloadSpan);
        _entries[entry.LogIndex] = entry;
    }

    internal void AddEntryOffset(ulong index, long offset, ulong term, ReadOnlySpan<byte> payload = default)
    {
        Voting.Record(index, term, payload);
        SourceHandoff.Record(index, term, payload);
        TargetStages.Record(index, term, payload);
        _entryOffsets[index] = (offset, term);
    }

    internal void AdvanceBaseline(SnapshotBaseline baseline)
    {
        // Callers hold _gate; this is the single paired mutation of the baseline and both indexes.
        RemoveEntriesThroughCore(baseline.LastIncludedIndex);
        RestoreBaseline(baseline);
    }

    internal void ShiftOffsets(long removedBytes)
    {
        ulong[] indexes = [.. _entryOffsets.Keys];
        for (var i = 0; i < indexes.Length; i++)
        {
            var index = indexes[i];
            var (offset, term) = _entryOffsets[index];
            _entryOffsets[index] = (offset - removedBytes, term);
        }
    }

    internal void ClearEntries()
    {
        // Caller hold _gate; both indexes reset together before a rebuild repopulates them.
        _entries.Clear();
        _entryOffsets.Clear();
        Voting.ClearSuffix();
        SourceHandoff.ClearSuffix();
        TargetStages.ClearSuffix();
    }

    /// <summary>Collects the committed entries in the exclusive <paramref name="appliedIndex" /> to inclusive <paramref name="commitIndex" /> range.</summary>
    /// <remarks>Callers hold the owning log's gate; applied payloads were released from memory, so the working set is bounded below by the durable applied watermark.</remarks>
    /// <param name="commitIndex">The inclusive committed index.</param>
    /// <param name="appliedIndex">The exclusive applied watermark.</param>
    /// <returns>The committed entries not yet applied.</returns>
    internal List<FollowerLogEntry> CollectCommittedEntries(ulong commitIndex, ulong appliedIndex)
    {
        var result = new List<FollowerLogEntry>();
        foreach (var pair in _entries)
        {
            if (pair.Key > commitIndex)
                break;

            // Applied entries were released from memory; their keys can still be present right after a
            // restart, so the working set is bounded below by the durable applied watermark.
            if (pair.Key <= appliedIndex)
                continue;

            result.Add(pair.Value);
        }

        return result;
    }

    /// <summary>Collects the committed entries that follow <paramref name="afterIndex" /> densely, up to <paramref name="commitIndex" /> and <paramref name="maxCount" />.</summary>
    /// <remarks>Callers hold the owning log's gate; the walk stops at the first index that is not retained in memory.</remarks>
    /// <param name="afterIndex">The exclusive index to collect after.</param>
    /// <param name="commitIndex">The inclusive committed index.</param>
    /// <param name="maxCount">The largest number of entries to collect.</param>
    /// <returns>The consecutive committed entries from <c language="csharp">afterIndex + 1</c>.</returns>
    internal List<FollowerLogEntry> CollectCommittedRange(ulong afterIndex, ulong commitIndex, int maxCount)
    {
        var result = new List<FollowerLogEntry>(afterIndex >= commitIndex ? 0 : int.CreateTruncating(Math.Min(ulong.CreateChecked(maxCount), commitIndex - afterIndex)));
        for (var index = afterIndex + 1; index <= commitIndex && result.Count < maxCount; index++)
        {
            if (!_entries.TryGetValue(index, out var entry))
                break;

            result.Add(entry);
        }

        return result;
    }

    /// <summary>Checks for an uncommitted entry of a term without copying its payload or the tail list.</summary>
    /// <param name="commitIndex">The durable committed boundary.</param>
    /// <param name="term">The leader term to find.</param>
    /// <returns>Whether an entry above the boundary has the requested term.</returns>
    internal bool HasUncommittedTerm(ulong commitIndex, ulong term)
    {
        foreach (var pair in _entries)
        {
            if (pair.Key > commitIndex && pair.Value.Term == term)
                return true;
        }

        return false;
    }

    /// <summary>Collects the uncommitted tail above <paramref name="commitIndex" />.</summary>
    /// <param name="commitIndex">The committed index bounding the tail below.</param>
    /// <returns>The uncommitted tail entries.</returns>
    internal List<FollowerLogEntry> CollectUncommittedTail(ulong commitIndex)
    {
        var result = new List<FollowerLogEntry>();
        foreach (var pair in _entries)
        {
            if (pair.Key <= commitIndex)
                continue;

            result.Add(pair.Value);
        }

        return result;
    }

    internal void ReleaseAppliedEntries(ulong index)
    {
        // Callers hold _gate; the offsets deliberately survive so durable truncation and applied-region
        // term verification keep working after the payloads are released.
        var released = new List<ulong>();
        foreach (var key in _entries.Keys)
        {
            if (key > index)
                break;

            released.Add(key);
        }

        for (var i = 0; i < released.Count; i++)
            _ = _entries.Remove(released[i]);
    }

    /// <summary>Makes a group log file the active one. Callers hold the owning log's gate.</summary>
    /// <param name="slot">The slot index of the file.</param>
    /// <param name="generation">The generation of the file.</param>
    internal void UseLog(int slot, ulong generation)
    {
        LogSlot = slot;
        LogGeneration = generation;
    }

    internal void RemoveEntriesAbove(ulong index)
    {
        RemoveEntriesAboveCore(index);
        Voting.RemoveAbove(index);
        SourceHandoff.RemoveAbove(index);
        TargetStages.RemoveAbove(index);
    }

    /// <summary>
    /// Installs the snapshot baseline without pruning the retained indexes. Reserved for paths whose index
    /// lifecycle is owned separately: snapshot publication retains the covered prefix until the applied watermark
    /// releases it, while recovery and installation rebuild both indexes from the retained tail afterward.
    /// </summary>
    /// <param name="baseline">The restored snapshot baseline.</param>
    internal void RestoreBaseline(SnapshotBaseline baseline)
    {
        Voting.RestoreBaseline(baseline);
        SourceHandoff.RestoreBaseline(baseline);
        TargetStages.RestoreBaseline(baseline);
    }

    /// <summary>Finds the start of a retained consecutive term run, without crossing the snapshot boundary.</summary>
    /// <param name="index">The index whose run is sought.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The retained run start, or the input index when it is not retained.</returns>
    internal ulong GetTermStart(ulong index, CancellationToken cancellationToken)
    {
        if (!_entryOffsets.TryGetValue(index, out var current))
            return index;

        var start = index;
        while (start > 0UL && _entryOffsets.TryGetValue(start - 1UL, out var previous) && previous.Term == current.Term)
        {
            cancellationToken.ThrowIfCancellationRequested();
            start--;
        }

        return start;
    }

    /// <summary>Reads the entry payload at <paramref name="index" /> without materializing a read-only wrapper.</summary>
    /// <param name="index">The journal index to look up.</param>
    /// <param name="entry">The stored entry when present.</param>
    /// <returns><see langword="true" /> when the index carries a payload.</returns>
    internal bool TryGetEntry(ulong index, out FollowerLogEntry entry) => _entries.TryGetValue(index, out entry);

    /// <summary>Reads the durable frame location at <paramref name="index" /> without materializing a read-only wrapper.</summary>
    /// <param name="index">The journal index to look up.</param>
    /// <param name="location">The frame offset and term when present.</param>
    /// <returns><see langword="true" /> when the index carries retained frame metadata.</returns>
    internal bool TryGetEntryOffset(ulong index, out (long Offset, ulong Term) location) => _entryOffsets.TryGetValue(index, out location);

    /// <summary>Removes every entry and its matching offset at indexes strictly above <paramref name="index" />.</summary>
    /// <remarks>
    /// The removal is driven from the offset index because it is the superset: applied frames may hold an offset
    /// without a payload, so enumerating entries alone would leave stale offsets readable by term lookups.
    /// </remarks>
    /// <param name="index">The highest index to retain.</param>
    private void RemoveEntriesAboveCore(ulong index)
    {
        var truncated = new List<ulong>();
        foreach (var key in _entryOffsets.Keys)
        {
            if (key > index)
                truncated.Add(key);
        }

        foreach (var key in _entries.Keys)
        {
            if (key > index && !_entryOffsets.ContainsKey(key))
                truncated.Add(key);
        }

        for (var i = 0; i < truncated.Count; i++)
        {
            _ = _entries.Remove(truncated[i]);
            _ = _entryOffsets.Remove(truncated[i]);
        }
    }

    /// <summary>Removes every entry and its matching offset at or below <paramref name="index" />.</summary>
    /// <remarks>Driven from the offset superset for the same reason as <see cref="RemoveEntriesAboveCore" />.</remarks>
    /// <param name="index">The lowest index to retain above.</param>
    private void RemoveEntriesThroughCore(ulong index)
    {
        var expired = new List<ulong>();
        foreach (var key in _entryOffsets.Keys)
        {
            if (key > index)
                break;

            expired.Add(key);
        }

        foreach (var key in _entries.Keys)
        {
            if (key > index)
                break;

            if (!_entryOffsets.ContainsKey(key))
                expired.Add(key);
        }

        for (var i = 0; i < expired.Count; i++)
        {
            _ = _entries.Remove(expired[i]);
            _ = _entryOffsets.Remove(expired[i]);
        }
    }
}
