using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>Bounds speculative retention and checks the exact committed source prefix used by pre-copy.</summary>
internal static class HandoffPrecopy
{
    internal const int MaximumEntries = 128;
    internal const int MaximumBytes = 1024 * 1024;
    internal const int MaximumChunks = 96;
    private const int MaximumSuffixBytes = 4 * 1024 * 1024;

    internal static bool WithinRetention(ulong first, ulong current) =>
        first <= current && current - first < MaximumEntries;

    internal static async Task<bool> CoversFenceAsync(
        IFollowerLog log, ReplicaTargetStageState candidate, ReplicaSourceHandoffRecord fence, ulong applied, CancellationToken token) =>
        await ReadCoveredAsync(log, candidate, fence, applied, token).ConfigureAwait(false) != null;

    internal static async Task<IReadOnlyList<FollowerLogEntry>?> ReadCoveredAsync(
        IFollowerLog log, ReplicaTargetStageState candidate, ReplicaSourceHandoffRecord fence, ulong applied, CancellationToken token)
    {
        if (candidate.SourceFreeze is not { } anchor || !candidate.IsPrecopy || candidate.Ready is not { } ready ||
            candidate.Intent != fence.Intent || fence.Position.Index > applied || !fence.Position.Follows(in ready) ||
            !WithinRetention(candidate.FirstIndex, fence.Position.Index) || candidate.FirstIndex != anchor.Index + 1)
            return null;

        if (await log.GetTermAtAsync(anchor.Index, token).ConfigureAwait(false) != anchor.Term)
            return null;

        var remaining = int.CreateChecked(fence.Position.Index - anchor.Index);
        var prefix = await log.ReadEntriesAsync(candidate.FirstIndex, remaining, token, MaximumSuffixBytes).ConfigureAwait(false);
        if (!prefix.Retained || prefix.CommitIndex < fence.Position.Index || prefix.Entries.Count != remaining)
            return null;

        for (var i = 0; i < prefix.Entries.Count; i++)
        {
            if (prefix.Entries[i].LogIndex != candidate.FirstIndex + ulong.CreateChecked(i))
                return null;
        }

        var last = prefix.Entries[^1];
        var valid = ReplicaSourceHandoffCodec.TryDecode(last.PayloadSpan, last.LogIndex, last.Term, out var committed) &&
            committed == fence && MatchesGeneration(prefix.Entries, candidate, ready, fence.ClusterId) &&
            await MatchesJournalAsync(log, candidate, fence.Position.Index, token).ConfigureAwait(false);
        return valid ? prefix.Entries : null;
    }

    private static bool MatchesGeneration(
        IReadOnlyList<FollowerLogEntry> entries, ReplicaTargetStageState candidate, HandoffLogPosition ready, Guid cluster)
    {
        if (ready.Index <= candidate.FirstIndex || ready.Index >= entries[^1].LogIndex ||
            candidate.ChunkIndexes.Count != candidate.ChunkCount || candidate.PrecopyDigests.Count != candidate.ChunkCount)
            return false;

        var first = entries[0];
        if (!ReplicaTargetStageCodec.TryDecode(first.PayloadSpan, first.LogIndex, first.Term, out var marker) ||
            marker.Action != ReplicaTargetStageAction.BeginPrecopy || !marker.SourceImage || marker.ClusterId != cluster ||
            marker.Intent != candidate.Intent || marker.SourceFreeze != candidate.SourceFreeze)
            return false;

        var manifest = entries[int.CreateChecked(ready.Index - candidate.FirstIndex)];
        if (!ReplicaTargetStageCodec.TryDecode(manifest.PayloadSpan, manifest.LogIndex, manifest.Term, out var seal) ||
            seal.Action != ReplicaTargetStageAction.PrecopySeal || seal.Position != ready || !seal.SourceImage ||
            seal.ClusterId != cluster || seal.Intent != candidate.Intent || seal.SourceFreeze != candidate.SourceFreeze ||
            seal.Sequence != candidate.ChunkCount || !string.Equals(seal.Digest, candidate.Digest, StringComparison.Ordinal))
            return false;

        // Verify the supplied offsets as well as the seal. A retry can reuse sequence numbers.
        var digest = ReplicaTargetStageDigest.Empty;
        var previous = candidate.FirstIndex;
        for (var sequence = 0; sequence < candidate.ChunkCount; sequence++)
        {
            var index = candidate.ChunkIndexes[sequence];
            if (index <= previous || index >= ready.Index)
                return false;

            var entry = entries[int.CreateChecked(index - candidate.FirstIndex)];
            if (!ReplicaTargetStageCodec.TryDecode(entry.PayloadSpan, index, entry.Term, out var chunk) ||
                chunk.Action != ReplicaTargetStageAction.PrecopyChunk || !chunk.SourceImage || chunk.ClusterId != cluster ||
                chunk.Intent != candidate.Intent || chunk.SourceFreeze != candidate.SourceFreeze || chunk.Sequence != sequence)
                return false;

            // The journal already hashes the payload when projecting each retained chunk.
            digest = ReplicaTargetStageDigest.Extend(digest, candidate.PrecopyDigests[sequence]);
            previous = index;
        }

        return string.Equals(digest, candidate.Digest, StringComparison.Ordinal);
    }

    private static async Task<bool> MatchesJournalAsync(
        IFollowerLog log, ReplicaTargetStageState candidate, ulong through, CancellationToken token)
    {
        ReplicaTargetStageState? committed;
        try
        {
            committed = await log.ReadPrecopyStageAsync(candidate.Intent.Slot, through, token).ConfigureAwait(false);
        }
        catch (ArgumentOutOfRangeException exception) when (string.Equals(exception.ParamName, "index", StringComparison.Ordinal))
        {
            // The committed prefix was compacted between reading the suffix and checking the generation.
            return false;
        }

        if (ReferenceEquals(committed, candidate))
            return true;
        if (committed == null || committed.FirstIndex != candidate.FirstIndex || committed.Ready != candidate.Ready ||
            committed.Intent != candidate.Intent || committed.SourceFreeze != candidate.SourceFreeze || committed.ChunkCount != candidate.ChunkCount ||
            !string.Equals(committed.Digest, candidate.Digest, StringComparison.Ordinal))
            return false;

        // A duplicate with the same sequence is ignored by the journal and cannot replace the original chunk.
        for (var i = 0; i < committed.ChunkCount; i++)
        {
            if (candidate.ChunkIndexes[i] != committed.ChunkIndexes[i] ||
                !string.Equals(candidate.PrecopyDigests[i], committed.PrecopyDigests[i], StringComparison.Ordinal))
                return false;
        }

        return true;
    }
}
