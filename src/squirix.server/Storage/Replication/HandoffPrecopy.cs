using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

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
        return ReplicaSourceHandoffCodec.TryDecode(last.PayloadSpan, last.LogIndex, last.Term, out var committed) && committed == fence
            ? prefix.Entries
            : null;
    }
}
