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
