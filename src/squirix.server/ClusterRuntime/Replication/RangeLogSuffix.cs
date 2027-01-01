using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

internal static class RangeLogSuffix
{
    private const int SuffixBytes = 4 * 1024 * 1024;

    /// <summary>A speculative image never bypasses the fence. Return the entire validated delta or fall back to a fresh export.</summary>
    /// <param name="log">The replica log.</param>
    /// <param name="pinned">The identity pinned for the speculative copy.</param>
    /// <param name="anchor">The last log position included in the copy.</param>
    /// <param name="fence">The source freeze record.</param>
    /// <param name="applied">The applied log position.</param>
    /// <param name="token">Cancels the asynchronous operation.</param>
    /// <returns>The verified suffix, or null if the export must be restarted.</returns>
    internal static async Task<IReadOnlyList<FollowerLogEntry>?> ReadSuffixAsync(
        IFollowerLog log,
        RangeTransferIdentity pinned,
        HandoffLogPosition anchor,
        RangeTransferRecord fence,
        ulong applied,
        CancellationToken token)
    {
        RangeTransferChunks.RequireFence(fence);
        if (pinned != fence.Identity || !Guid.TryParseExact(log.GroupId, "N", out var group) || group != pinned.Parent.Owner || !anchor.IsValid() ||
            !fence.Position.Follows(in anchor) || fence.Position.Index > applied || !HandoffPrecopy.WithinRetention(anchor.Index + 1, fence.Position.Index))
            return null;

        var count = int.CreateChecked(fence.Position.Index - anchor.Index);
        var prefix = await log.ReadEntriesAsync(anchor.Index + 1, count, token, SuffixBytes).ConfigureAwait(false);
        return ValidateSuffix(in prefix, anchor, fence);
    }

    internal static IReadOnlyList<FollowerLogEntry>? ValidateSuffix(in FollowerLogEntriesRead prefix, HandoffLogPosition anchor, RangeTransferRecord fence)
    {
        RangeTransferChunks.RequireFence(fence);
        if (!anchor.IsValid() || !fence.Position.Follows(in anchor) || !prefix.Retained || prefix.PrevLogIndex != anchor.Index || prefix.PrevLogTerm != anchor.Term ||
            prefix.CommitIndex < fence.Position.Index || prefix.LastLogIndex < prefix.CommitIndex || prefix.Entries.Count > HandoffPrecopy.MaximumEntries ||
            ulong.CreateTruncating(prefix.Entries.Count) != fence.Position.Index - anchor.Index)
            return null;

        var remaining = SuffixBytes;
        var previous = anchor;
        var codec = new RangeMutationCodec(fence.Identity.Cluster, fence.Identity.Parent, fence.Identity.SourceConfiguration);
        for (var i = 0; i < prefix.Entries.Count; i++)
        {
            var entry = prefix.Entries[i];
            var position = new HandoffLogPosition(entry.LogIndex, entry.Term);
            if (entry.LogIndex != previous.Index + 1 || !position.Follows(in previous) || entry.Payload.Length > remaining)
                return null;

            remaining -= entry.Payload.Length;
            if (entry.LogIndex == fence.Position.Index)
                return position == fence.Position && entry.PayloadSpan.SequenceEqual(fence.Encode()) ? prefix.Entries : null;

            if (!ReplicaEntryPolicy.IsLeaderNoop(in entry) && !ValidMutation(in entry, position, in codec))
                return null;

            previous = position;
        }

        return null;
    }

    private static bool ValidMutation(in FollowerLogEntry entry, HandoffLogPosition position, in RangeMutationCodec codec)
    {
        if (!entry.PayloadSpan.StartsWith("SQR3"u8))
            return false;

        try
        {
            _ = codec.Decode(entry.Payload, position);
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }
}
