using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reassembles one isolated target stage from the retained committed prefix. The caller owns the spill stream.</summary>
internal static class RangeParticipantStage
{
    // The target may have changed leaders after any chunk. Use the existing first-chunk pin and
    // stop at the retry frame, without copying the data stream or scanning the earlier group WAL.
    internal static async Task<bool> VerifyReceiptsAsync(RangeTransferReplay replay, RangeTransferRecord seal,
        Func<ulong, CancellationToken, Task<FollowerLogEntriesRead>> read, CancellationToken token)
    {
        var attempt = seal.Identity.Attempt;
        if (seal.Step != RangeTransferStep.Seal || !replay.TryGetReceiptPin(attempt, out var first, out var reserved) ||
            replay.Latest(attempt) is not { Step: RangeTransferStep.Chunk } latest || latest.Identity != seal.Identity ||
            latest.Freeze != seal.Freeze || latest.Sequence != seal.Sequence || latest.Digest != seal.Digest)
            return false;

        int sequence = 0;
        int copied = 0;
        byte[]? frame = null;
        for (ulong index = first; index <= latest.Position.Index; index++)
        {
            token.ThrowIfCancellationRequested();
            var prefix = await read(index, token).ConfigureAwait(false);
            if (!prefix.Retained || prefix.CommitIndex < latest.Position.Index || prefix.Entries.Count != 1 ||
                prefix.Entries[0].LogIndex != index)
                return false;
            var entry = prefix.Entries[0];
            if (!ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
                continue;
            var chunk = RangeTransferRecord.Decode(entry.PayloadSpan);
            if (chunk.Identity.Attempt != attempt)
                continue;
            if (chunk.Step != RangeTransferStep.Chunk || chunk.Sequence != sequence || chunk.Identity != seal.Identity ||
                chunk.Freeze != seal.Freeze || chunk.Position != new HandoffLogPosition(index, entry.Term))
                return false;

            int offset = 0;
            if (frame == null)
            {
                if (index != first || !RangeRetryCheckpoint.TryMeasureImport(chunk.Chunk.Span, out var budget, out offset, out int size) ||
                    budget != reserved || size > ReplicaTransferOptions.MessageBudgetBytes)
                    return false;
                frame = GC.AllocateUninitializedArray<byte>(size);
            }

            int count = Math.Min(frame.Length - copied, chunk.Chunk.Length - offset);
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

    internal static async Task<Stream> OpenAsync(IFollowerLog log, RangeTransferRecord activation, CancellationToken token)
    {
        if (!Guid.TryParseExact(log.GroupId, "N", out var group) || group != activation.Identity.Target)
            throw new InvalidDataException("Range activation belongs to another data group.");

        var snapshot = await log.ReadRangeImageAsync(token).ConfigureAwait(false);
        return await RecoverAsync(snapshot, activation,
            (index, cancellation) => log.ReadEntriesAsync(index, 1, cancellation, HandoffFields.ImageChunkBytes + 32768), token).ConfigureAwait(false);
    }

    internal static async Task<Stream> RecoverAsync(
        RangeGroupImage? snapshot, RangeTransferRecord activation,
        Func<ulong, CancellationToken, Task<FollowerLogEntriesRead>> read, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        _ = activation.Encode();
        var identity = activation.Identity;
        if (activation.Step != RangeTransferStep.Activate || activation.Seal is not { } expected ||
            (snapshot != null && (snapshot.Cluster != identity.Cluster || snapshot.Group != identity.Target ||
                snapshot.Configuration > identity.TargetConfiguration || !activation.Position.Follows(snapshot.Applied))))
            throw new InvalidDataException("A sealed target and its preceding snapshot are required.");

        var fence = new RangeTransferRecord(identity, activation.Freeze, RangeTransferStep.Freeze,
            activation.Freeze, 0, ReplicaTargetStageDigest.Empty);
        var stream = CreateSpill();
        try
        {
            var receiver = new RangeTransferChunks(fence, stream);
            var sealedStage = false;
            var previous = default(HandoffLogPosition);
            if (snapshot != null)
            {
                foreach (var frame in snapshot.History)
                {
                    token.ThrowIfCancellationRequested();
                    if (RangeGeometryRecord.HasMarker(frame.Span))
                        continue;
                    var record = RangeTransferRecord.Decode(frame.Span);
                    if (!record.Position.Follows(previous) ||
                        (record.Position != snapshot.Applied && !snapshot.Applied.Follows(record.Position)))
                        throw new InvalidDataException("Unordered range snapshot history.");

                    previous = record.Position;
                    await ConsumeAsync(record).ConfigureAwait(false);
                }

                previous = snapshot.Applied;
            }

            while (previous.Index < activation.Position.Index - 1)
            {
                token.ThrowIfCancellationRequested();
                var prefix = await read(previous.Index + 1, token).ConfigureAwait(false);
                if (!prefix.Retained || prefix.PrevLogIndex != previous.Index || prefix.PrevLogTerm != previous.Term ||
                    prefix.Entries.Count != 1 || prefix.CommitIndex < activation.Position.Index - 1 || prefix.LastLogIndex < prefix.CommitIndex)
                    throw new InvalidDataException("Missing committed range stage prefix.");

                var entry = prefix.Entries[0];
                if (entry.LogIndex != previous.Index + 1 || entry.Term == 0 || entry.Term < previous.Term ||
                    entry.Term > activation.Position.Term)
                    throw new InvalidDataException("Range stage log position mismatch.");

                previous = new HandoffLogPosition(entry.LogIndex, entry.Term);
                if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
                {
                    var record = RangeTransferRecord.Decode(entry.PayloadSpan);
                    if (record.Position != previous)
                        throw new InvalidDataException("Range stage frame differs from its log envelope.");

                    await ConsumeAsync(record).ConfigureAwait(false);
                }
            }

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

    internal static FileStream CreateSpill()
    {
        var options = new FileStreamOptions
        {
            Mode = FileMode.CreateNew,
            Share = FileShare.None,
            Access = FileAccess.ReadWrite,
            Options = FileOptions.Asynchronous | FileOptions.DeleteOnClose | FileOptions.SequentialScan,
        };
        if (!OperatingSystem.IsWindows())
            options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;

        return new FileStream(Path.Join(Path.GetTempPath(), Path.GetRandomFileName()), options);
    }
}
