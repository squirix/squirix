using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reassembles one isolated target stage from the retained committed prefix. The caller owns the spill stream.</summary>
internal static class RangeParticipantStage
{
    internal static Stream CreateSpill() => new RangeSpillStream();

    internal static async Task<Stream> OpenAsync(IFollowerLog log, RangeTransferRecord activation, CancellationToken token)
    {
        if (!Guid.TryParseExact(log.GroupId, "N", out var group) || group != activation.Identity.Target)
            throw new InvalidDataException("Range activation belongs to another data group.");

        var snapshot = await log.ReadRangeImageAsync(token).ConfigureAwait(false);
        return await RecoverAsync(snapshot, activation, (index, cancellation) => log.ReadEntriesAsync(index, 1, cancellation, HandoffFields.ImageChunkBytes + 32768), token)
           .ConfigureAwait(false);
    }

    internal static async Task<Stream> RecoverAsync(
        RangeGroupImage? snapshot,
        RangeTransferRecord activation,
        Func<ulong, CancellationToken, Task<FollowerLogEntriesRead>> read,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        _ = activation.Encode();
        var expected = RequireSeal(snapshot, activation);
        var identity = activation.Identity;
        var fence = new RangeTransferRecord(identity, activation.Freeze, RangeTransferStep.Freeze, activation.Freeze, 0, ReplicaTargetStageDigest.Empty);
        var stream = CreateSpill();
        try
        {
            var receiver = new RangeTransferChunks(fence, stream);
            var sealedStage = false;
            Func<RangeTransferRecord, ValueTask> consume = ConsumeAsync;
            if (snapshot != null)
                await ReplaySnapshotAsync(snapshot, consume, token).ConfigureAwait(false);

            await ReplayLogAsync(snapshot?.Applied ?? default, activation, read, consume, token).ConfigureAwait(false);

            token.ThrowIfCancellationRequested();
            if (!sealedStage)
                throw new InvalidDataException("The committed activation has no corresponding seal.");

            stream.Position = 0;
            return stream;

            async ValueTask ConsumeAsync(RangeTransferRecord record)
            {
                if (record.Identity.Attempt != identity.Attempt)
                    return;

                if (sealedStage || record.Identity != identity || record.Freeze != activation.Freeze)
                    throw new InvalidDataException("Conflicting target attempt in range stage history.");

                if (record.Step == RangeTransferStep.Chunk)
                {
                    await receiver.AppendAsync(record, record.Position, token).ConfigureAwait(false);
                    return;
                }

                if (record.Step != RangeTransferStep.Seal || record.Position != expected)
                    throw new InvalidDataException("The target history does not end at the authorized seal.");

                var manifest = new RangeTransferManifest(identity, activation.Freeze, stream.Length, activation.Sequence, activation.Digest);
                await receiver.VerifyAsync(manifest, record, expected, token).ConfigureAwait(false);
                sealedStage = true;
            }
        }
        catch
        {
            await stream.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// The target may have changed leaders after any chunk. Use the existing first-chunk pin and
    /// stop at the retry frame, without copying the data stream or scanning the earlier group WAL.
    /// </summary>
    /// <param name="replay">The replay state.</param>
    /// <param name="seal">The log position that seals the staged image.</param>
    /// <param name="read">Reads the stored outcome.</param>
    /// <param name="token">Cancels the asynchronous operation.</param>
    /// <returns>Whether every receipt was verified.</returns>
    internal static async Task<bool> VerifyReceiptsAsync(
        RangeTransferReplay replay,
        RangeTransferRecord seal,
        Func<ulong, CancellationToken, Task<FollowerLogEntriesRead>> read,
        CancellationToken token)
    {
        var attempt = seal.Identity.Attempt;
        if (seal.Step != RangeTransferStep.Seal || !replay.TryGetReceiptPin(attempt, out var first, out var reserved) ||
            replay.Latest(attempt) is not { Step: RangeTransferStep.Chunk } latest || latest.Identity != seal.Identity || latest.Freeze != seal.Freeze ||
            latest.Sequence != seal.Sequence || !string.Equals(latest.Digest, seal.Digest, StringComparison.Ordinal))
            return false;

        var sequence = 0;
        var copied = 0;
        byte[]? frame = null;
        for (var index = first; index <= latest.Position.Index; index++)
        {
            token.ThrowIfCancellationRequested();
            var prefix = await read(index, token).ConfigureAwait(false);
            if (!TryReadChunk(in prefix, seal, latest.Position.Index, index, sequence, out var chunk))
                return false;
            if (chunk == null)
                continue;

            var offset = 0;
            frame ??= StartReceiptFrame(chunk, reserved, index == first, out offset);
            if (frame == null)
                return false;

            var count = Math.Min(frame.Length - copied, chunk.Chunk.Length - offset);
            chunk.Chunk.Span.Slice(offset, count).CopyTo(frame.AsSpan(copied));
            copied += count;
            if (copied == frame.Length)
                return RangeRetryCheckpoint.TryUnpack(frame, out _, out var receipts) && RangeReceiptBudget.Of(receipts) == reserved;
            if (chunk.Chunk.Length != HandoffFields.ImageChunkBytes)
                return false;
            sequence++;
        }

        return false;
    }

    private static async Task ReplayLogAsync(
        HandoffLogPosition previous,
        RangeTransferRecord activation,
        Func<ulong, CancellationToken, Task<FollowerLogEntriesRead>> read,
        Func<RangeTransferRecord, ValueTask> consume,
        CancellationToken token)
    {
        while (previous.Index < activation.Position.Index - 1)
        {
            token.ThrowIfCancellationRequested();
            var prefix = await read(previous.Index + 1, token).ConfigureAwait(false);
            if (!prefix.Retained || prefix.PrevLogIndex != previous.Index || prefix.PrevLogTerm != previous.Term || prefix.Entries.Count != 1 ||
                prefix.CommitIndex < activation.Position.Index - 1 || prefix.LastLogIndex < prefix.CommitIndex)
                throw new InvalidDataException("Missing committed range stage prefix.");

            var entry = prefix.Entries[0];
            if (entry.LogIndex != previous.Index + 1 || entry.Term == 0 || entry.Term < previous.Term || entry.Term > activation.Position.Term)
                throw new InvalidDataException("Range stage log position mismatch.");

            previous = new HandoffLogPosition(entry.LogIndex, entry.Term);
            if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
            {
                var record = RangeTransferRecord.Decode(entry.PayloadSpan);
                if (record.Position != previous)
                    throw new InvalidDataException("Range stage frame differs from its log envelope.");

                await consume(record).ConfigureAwait(false);
            }
        }
    }

    private static async Task ReplaySnapshotAsync(RangeGroupImage snapshot, Func<RangeTransferRecord, ValueTask> consume, CancellationToken token)
    {
        var previous = default(HandoffLogPosition);
        foreach (var frame in snapshot.History)
        {
            token.ThrowIfCancellationRequested();
            if (RangeGeometryRecord.HasMarker(frame.Span))
                continue;
            var record = RangeTransferRecord.Decode(frame.Span);
            if (!record.Position.Follows(in previous) || (record.Position != snapshot.Applied && !snapshot.Applied.Follows(record.Position)))
                throw new InvalidDataException("Unordered range snapshot history.");

            previous = record.Position;
            await consume(record).ConfigureAwait(false);
        }
    }

    private static HandoffLogPosition RequireSeal(RangeGroupImage? snapshot, RangeTransferRecord activation)
    {
        var identity = activation.Identity;
        var valid = activation is { Step: RangeTransferStep.Activate, Seal: not null } && (snapshot == null || (snapshot.Cluster == identity.Cluster &&
                                                                                                                snapshot.Group == identity.Target &&
                                                                                                                snapshot.Configuration <= identity.TargetConfiguration &&
                                                                                                                activation.Position.Follows(snapshot.Applied)));
        return valid ? activation.Seal.GetValueOrDefault() : throw new InvalidDataException("A sealed target and its preceding snapshot are required.");
    }

    private static byte[]? StartReceiptFrame(RangeTransferRecord chunk, RangeReceiptBudget reserved, bool first, out int offset)
    {
        offset = 0;
        if (!first || !RangeRetryCheckpoint.TryMeasureImport(chunk.Chunk.Span, out var budget, out offset, out var size))
            return null;

        var fits = budget == reserved && size <= ReplicaTransferOptions.MessageBudgetBytes;
        return fits ? GC.AllocateUninitializedArray<byte>(size) : null;
    }

    private static bool TryReadChunk(in FollowerLogEntriesRead prefix, RangeTransferRecord seal, ulong committed, ulong index, int sequence, out RangeTransferRecord? chunk)
    {
        chunk = null;
        if (!prefix.Retained || prefix.CommitIndex < committed || prefix.Entries.Count != 1 || prefix.Entries[0].LogIndex != index)
            return false;

        var entry = prefix.Entries[0];
        if (!ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
            return true;

        var record = RangeTransferRecord.Decode(entry.PayloadSpan);
        if (record.Identity.Attempt != seal.Identity.Attempt)
            return true;

        chunk = record;
        return record.Step == RangeTransferStep.Chunk && record.Sequence == sequence && record.Identity == seal.Identity && record.Freeze == seal.Freeze &&
               record.Position == new HandoffLogPosition(index, entry.Term);
    }
}
