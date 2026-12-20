using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

internal sealed record RangeTransferManifest(
    RangeTransferIdentity Identity, HandoffLogPosition Freeze, long Length, int Count, string Digest);

/// <summary>Single apply-driver receiver over a private generation. A failed stage must be rebuilt from the participant log.</summary>
internal sealed class RangeTransferChunks
{
    private const int SuffixBytes = 4 * 1024 * 1024;
    private readonly Stream _stage;
    private readonly RangeTransferRecord _fence;
    private readonly RangeTransferReplay _replay;
    private long _length;
    private bool _closed;

    internal RangeTransferChunks(RangeTransferRecord fence, Stream isolatedStage)
    {
        RequireFence(fence);
        if (!isolatedStage.CanSeek || !isolatedStage.CanRead || !isolatedStage.CanWrite || isolatedStage.Length != 0 || isolatedStage.Position != 0)
            throw new InvalidDataException("A fresh isolated range stage is required.");

        _fence = fence;
        _stage = isolatedStage;
        _replay = new RangeTransferReplay(fence.Identity.Cluster, fence.Identity.Target, fence.Identity.TargetConfiguration);
    }

    // The caller pins a dedicated source view. The send callback borrows the buffer until its await completes.
    internal static ValueTask<RangeTransferManifest> SendAsync(
        RangeTransferRecord fence, Stream source, long length,
        Func<int, ReadOnlyMemory<byte>, string, CancellationToken, ValueTask> send, CancellationToken token, int readAhead = 1)
    {
        RequireFence(fence);
        ArgumentNullException.ThrowIfNull(send);
        ArgumentOutOfRangeException.ThrowIfLessThan(readAhead, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(readAhead, 3);
        return StreamAsync(fence.Identity, fence.Position, source, length, send, token, readAhead);
    }

    internal async ValueTask AppendAsync(RangeTransferRecord record, HandoffLogPosition expected, CancellationToken token)
    {
        RequireParticipant(record, RangeTransferStep.Chunk);
        _closed = true;
        var frame = record.Encode();
        _replay.Append(frame, expected);
        if (_stage.Position != _length || _stage.Length != _length || _length % ImageChunkBytes != 0)
            throw new InvalidDataException("Invalid range stage boundary.");

        await _stage.WriteAsync(record.Chunk, token).ConfigureAwait(false);
        _length = checked(_length + record.Chunk.Length);
        _closed = false;
    }

    // Read back under the same exclusive lease. The caller must commit the seal on a quorum before activation.
    internal async ValueTask VerifyAsync(
        RangeTransferManifest manifest, RangeTransferRecord seal, HandoffLogPosition expected, CancellationToken token)
    {
        RequireParticipant(seal, RangeTransferStep.Seal);
        _closed = true;
        _replay.Append(seal.Encode(), expected);
        var actual = new RangeTransferManifest(seal.Identity, seal.Freeze, _length, seal.Sequence, seal.Digest);
        if (actual != manifest)
            throw new InvalidDataException("The staged prefix differs from the pinned export.");

        await _stage.FlushAsync(token).ConfigureAwait(false);
        if (!await CanReuseAsync(manifest, actual, _stage, token).ConfigureAwait(false))
            throw new InvalidDataException("The isolated range stage failed readback.");
    }

    internal static async ValueTask<bool> CanReuseAsync(
        RangeTransferManifest expected, RangeTransferManifest local, Stream pinned, CancellationToken token)
    {
        if (local != expected || !expected.Identity.IsValid() || !expected.Freeze.IsValid() ||
            !pinned.CanRead || !pinned.CanSeek || pinned.Length != expected.Length)
            return false;

        pinned.Position = 0;
        var verified = await StreamAsync(expected.Identity, expected.Freeze, pinned, expected.Length, null, token).ConfigureAwait(false);
        pinned.Position = 0;
        return verified == expected;
    }

    // A speculative image never bypasses the fence. Return the entire validated delta or fall back to a fresh export.
    internal static async Task<IReadOnlyList<FollowerLogEntry>?> ReadSuffixAsync(
        IFollowerLog log, RangeTransferIdentity pinned, HandoffLogPosition anchor, RangeTransferRecord fence,
        ulong applied, CancellationToken token)
    {
        RequireFence(fence);
        if (pinned != fence.Identity || !Guid.TryParseExact(log.GroupId, "N", out var group) || group != pinned.Parent.Owner ||
            !anchor.IsValid() || !fence.Position.Follows(anchor) || fence.Position.Index > applied ||
            !HandoffPrecopy.WithinRetention(anchor.Index + 1, fence.Position.Index))
            return null;

        var count = checked((int)(fence.Position.Index - anchor.Index));
        var prefix = await log.ReadEntriesAsync(anchor.Index + 1, count, token, SuffixBytes).ConfigureAwait(false);
        return ValidateSuffix(prefix, anchor, fence);
    }

    internal static IReadOnlyList<FollowerLogEntry>? ValidateSuffix(
        in FollowerLogEntriesRead prefix, HandoffLogPosition anchor, RangeTransferRecord fence)
    {
        RequireFence(fence);
        if (!anchor.IsValid() || !fence.Position.Follows(anchor) || !prefix.Retained ||
            prefix.PrevLogIndex != anchor.Index || prefix.PrevLogTerm != anchor.Term ||
            prefix.CommitIndex < fence.Position.Index || prefix.LastLogIndex < prefix.CommitIndex ||
            prefix.Entries.Count > HandoffPrecopy.MaximumEntries ||
            (ulong)prefix.Entries.Count != fence.Position.Index - anchor.Index)
            return null;

        var remaining = SuffixBytes;
        var previous = anchor;
        var codec = new RangeMutationCodec(fence.Identity.Cluster, fence.Identity.Parent, fence.Identity.SourceConfiguration);
        foreach (var entry in prefix.Entries)
        {
            var position = new HandoffLogPosition(entry.LogIndex, entry.Term);
            if (entry.LogIndex != previous.Index + 1 || !position.Follows(previous) || entry.Payload.Length > remaining)
                return null;

            remaining -= entry.Payload.Length;
            if (entry.LogIndex == fence.Position.Index)
                return position == fence.Position && entry.PayloadSpan.SequenceEqual(fence.Encode()) ? prefix.Entries : null;

            if (!ReplicaEntryPolicy.IsLeaderNoop(in entry))
            {
                if (!entry.PayloadSpan.StartsWith("SQR3"u8))
                    return null;
                try
                {
                    _ = codec.Decode(entry.Payload, position);
                }
                catch (InvalidDataException)
                {
                    return null;
                }
            }

            previous = position;
        }

        return null;
    }

    private static async ValueTask<RangeTransferManifest> StreamAsync(
        RangeTransferIdentity identity, HandoffLogPosition freeze, Stream source, long length,
        Func<int, ReadOnlyMemory<byte>, string, CancellationToken, ValueTask>? send, CancellationToken token, int readAhead = 0)
    {
        if (length < 0 || length > (long)int.MaxValue * ImageChunkBytes)
            throw new InvalidDataException("Unsupported range image length.");

        var count = checked((int)((length + ImageChunkBytes - 1) / ImageChunkBytes));
        var width = Math.Clamp(count, 1, readAhead + 1);
        using var window = width > 1 ? CancellationTokenSource.CreateLinkedTokenSource(token) : null;
        var buffers = new byte[width][];
        var reads = new Task[width];
        Task tail = Task.CompletedTask;
        try
        {
            var digest = ReplicaTargetStageDigest.Empty;
            for (var i = 0; i < width; i++)
            {
                buffers[i] = ArrayPool<byte>.Shared.Rent(ImageChunkBytes);
                if (width > 1)
                    reads[i] = tail = ReadAfterAsync(tail, Part(i), window!.Token);
            }

            for (var sequence = 0; sequence < count; sequence++)
            {
                var cell = sequence % width;
                var part = Part(sequence);
                if (width == 1)
                    await source.ReadExactlyAsync(part, token).ConfigureAwait(false);
                else
                    await reads[cell].ConfigureAwait(false);

                token.ThrowIfCancellationRequested();
                var hash = ReplicaTargetStageDigest.Hash(part.Span);
                digest = ReplicaTargetStageDigest.Extend(digest, hash);
                if (send != null)
                    await send(sequence, part, hash, token).ConfigureAwait(false);

                // Only recycle a frame once its durable append has stopped borrowing it.
                if (width > 1 && sequence < count - width)
                    reads[cell] = tail = ReadAfterAsync(tail, Part(sequence + width), window!.Token);
            }

            token.ThrowIfCancellationRequested();
            if (await source.ReadAsync(buffers[0].AsMemory(0, 1), token).ConfigureAwait(false) != 0)
                throw new InvalidDataException("Trailing bytes after the range export.");

            return new RangeTransferManifest(identity, freeze, length, count, digest);
        }
        finally
        {
            try
            {
                if (!tail.IsCompleted)
                    await window!.CancelAsync().ConfigureAwait(false);
            }
            finally
            {
                // A failed send wins over a speculative read failure. Drain even if cancellation callbacks throw.
                await tail.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                foreach (var buffer in buffers)
                {
                    if (buffer != null)
                        ArrayPool<byte>.Shared.Return(buffer, clearArray: true);
                }
            }
        }

        Memory<byte> Part(int index) =>
            buffers[index % width].AsMemory(0, (int)Math.Min(length - ((long)index * ImageChunkBytes), ImageChunkBytes));

        // A Stream has one cursor. Serialize reads with each other while overlapping them with the current send.
        async Task ReadAfterAsync(Task previous, Memory<byte> destination, CancellationToken cancellation)
        {
            await previous.ConfigureAwait(false);
            cancellation.ThrowIfCancellationRequested();
            await source.ReadExactlyAsync(destination, cancellation).ConfigureAwait(false);
        }
    }

    private static void RequireFence(RangeTransferRecord fence)
    {
        if (fence.Step != RangeTransferStep.Freeze || fence.Sequence != 0 || fence.Digest != ReplicaTargetStageDigest.Empty)
            throw new InvalidDataException("The export needs an exact source freeze.");

        _ = fence.Encode();
    }

    private void RequireParticipant(RangeTransferRecord record, RangeTransferStep step)
    {
        if (_closed || record.Step != step || record.Identity != _fence.Identity || record.Freeze != _fence.Position)
            throw new InvalidDataException("Range record is outside the authorized participant generation.");
    }
}
