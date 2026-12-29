using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Reads committed catalog records, including applied handoff steps between checkpoints.</summary>
internal static class CatalogLogReplay
{
    /// <summary>One split and one single-batch transfer each take four catalog commands.</summary>
    private const ulong CheckpointInterval = 8;
    private const int ReplayBatch = 64;

    internal static bool CanDefer(CatalogCheckpoint next, bool preparationOnly = false)
    {
        var index = next.Revision;
        if (index % CheckpointInterval == 0 || next.Ranges is not { } ranges)
            return false;

        // Only actual decision progress can be reconstructed this way. In particular a vote,
        // admission, group change, policy edit or completed expansion always gets its own checkpoint.
        foreach (var item in ranges.Metadata.Decisions)
        {
            if (item.Aborted)
                continue;

            if (item.Reservation == index || item.Decision == index)
                return true;

            if (preparationOnly)
                continue;

            if (item.Published == index)
                return true;

            if (item.Released == index && ranges.Metadata.Expansion is { Completed: 0 } expansion && item.Change.Plan == expansion.Plan)
                return true;
        }

        return false;
    }

    internal static async ValueTask<IReadOnlyList<FollowerLogEntry>> ReadReplayBatchAsync(
        IFollowerLog log,
        ulong position,
        ulong applied,
        CancellationToken cancellationToken)
    {
        // After restart, entries through the durable applied watermark may only have retained disk offsets.
        var entries = position < applied
            ? (await log.ReadEntriesAsync(position + 1, ReplayBatch, cancellationToken).ConfigureAwait(false)).Entries
            : await log.GetCommittedEntriesAsync(position, ReplayBatch, cancellationToken).ConfigureAwait(false);
        return entries.Count == 0 ? throw new InvalidDataException("Catalog log is missing part of its committed suffix.") : entries;
    }

    internal static async Task<CatalogCheckpoint> RestoreAppliedAsync(
        IFollowerLog log,
        CatalogGenesisFile genesis,
        CatalogCheckpoint checkpoint,
        ulong applied,
        CancellationToken token)
    {
        var length = applied - checkpoint.Revision;
        if (length >= CheckpointInterval || checkpoint.Ranges == null || checkpoint.ClusterId != genesis.Manifest.ClusterId)
            throw new InvalidDataException("Catalog checkpoint is too far behind the applied log.");

        // Applied payloads can already be evicted from memory. Read the original frames by offset.
        var count = int.CreateChecked(length);
        var batch = await log.ReadEntriesAsync(checkpoint.Revision + 1, count, token).ConfigureAwait(false);
        if (!batch.Retained || batch.CommitIndex < applied || batch.Entries.Count != count)
            throw new InvalidDataException("Catalog log is missing applied handoff entries.");

        for (var i = 0; i < count; i++)
        {
            var entry = batch.Entries[i];
            if (entry.LogIndex != checkpoint.Revision + 1)
                throw new InvalidDataException("Catalog handoff replay cannot cross a gap.");

            var next = CatalogLogApply.Apply(checkpoint, genesis, in entry, true);
            next.Validate();
            checkpoint.ValidateSuccessor(next);
            if (!CanDefer(next))
                throw new InvalidDataException("Catalog log crossed a mandatory checkpoint boundary.");

            checkpoint = next;
        }

        return checkpoint;
    }
}
