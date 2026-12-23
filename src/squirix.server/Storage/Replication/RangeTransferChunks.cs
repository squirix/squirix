using System;
using System.Buffers;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>Single apply-driver receiver over a private generation. A failed stage must be rebuilt from the participant log.</summary>
internal sealed class RangeTransferChunks
{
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

    /// <summary>The caller pins a dedicated source view. The send callback borrows the buffer until its await completes.</summary>
    /// <param name="fence">The source freeze record.</param>
    /// <param name="source">The source of the operation.</param>
    /// <param name="length">The expected image length in bytes.</param>
    /// <param name="send">The callback that delivers each chunk.</param>
    /// <param name="token">Cancels the asynchronous operation.</param>
    /// <param name="readAhead">The maximum number of chunks prepared ahead of delivery.</param>
    /// <returns>The manifest of the transmitted image.</returns>
    internal static ValueTask<RangeTransferManifest> SendAsync(
        RangeTransferRecord fence,
        Stream source,
        long length,
        Func<int, ReadOnlyMemory<byte>, string, CancellationToken, ValueTask> send,
        CancellationToken token,
        int readAhead = 1)
    {
        RequireFence(fence);
        ArgumentNullException.ThrowIfNull(send);
        ArgumentOutOfRangeException.ThrowIfLessThan(readAhead, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(readAhead, 3);
        return StreamAsync(fence.Identity, fence.Position, source, length, send, token, readAhead);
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

    internal static void RequireFence(RangeTransferRecord fence)
    {
        var emptyDigest = ReplicaTargetStageDigest.Empty;
        if (fence.Step != RangeTransferStep.Freeze || fence.Sequence != 0 || !string.Equals(fence.Digest, emptyDigest, StringComparison.Ordinal))
            throw new InvalidDataException("The export needs an exact source freeze.");

        _ = fence.Encode();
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

    /// <summary>Read back under the same exclusive lease. The caller must commit the seal on a quorum before activation.</summary>
    /// <param name="manifest">The expected transfer manifest.</param>
    /// <param name="seal">The log position that seals the staged image.</param>
    /// <param name="expected">The expected value for validation.</param>
    /// <param name="token">Cancels the asynchronous operation.</param>
    /// <returns>An operation that completes after verification.</returns>
    /// <exception cref="InvalidDataException">The seal, manifest or staged bytes do not match the pinned export.</exception>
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

    private static async ValueTask<RangeTransferManifest> StreamAsync(
        RangeTransferIdentity identity,
        HandoffLogPosition freeze,
        Stream source,
        long length,
        Func<int, ReadOnlyMemory<byte>, string, CancellationToken, ValueTask>? send,
        CancellationToken token,
        int readAhead = 0)
    {
        var count = ChunkCount(length);
        var width = Math.Clamp(count, 1, readAhead + 1);
        using var window = width > 1 ? CancellationTokenSource.CreateLinkedTokenSource(token) : null;
        var readToken = window?.Token ?? token;
        var buffers = new byte[width][];
        var reads = new Task[width];
        var tail = Task.CompletedTask;
        try
        {
            var digest = ReplicaTargetStageDigest.Empty;
            for (var i = 0; i < width; i++)
            {
                buffers[i] = ArrayPool<byte>.Shared.Rent(ImageChunkBytes);
                if (width > 1)
                    reads[i] = tail = ReadAfterAsync(source, reads, i, Part(buffers, length, i), readToken);
            }

            for (var sequence = 0; sequence < count; sequence++)
            {
                var cell = sequence % width;
                var part = Part(buffers, length, sequence);
                await ReadPartAsync(source, part, reads, cell, token).ConfigureAwait(false);

                token.ThrowIfCancellationRequested();
                var hash = ReplicaTargetStageDigest.Hash(part.Span);
                digest = ReplicaTargetStageDigest.Extend(digest, hash);
                if (send != null)
                    await send(sequence, part, hash, token).ConfigureAwait(false);

                // Only recycle a frame once its durable append has stopped borrowing it.
                if (width > 1 && sequence < count - width)
                    reads[cell] = tail = ReadAfterAsync(source, reads, sequence + width, Part(buffers, length, sequence + width), readToken);
            }

            await EnsureEndAsync(source, buffers[0], token).ConfigureAwait(false);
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
                ReturnBuffers(buffers);
            }
        }
    }

    private static async Task ReadAfterAsync(Stream source, Task[] reads, int index, Memory<byte> destination, CancellationToken token)
    {
        // The stream has one cursor. Every prefetched read follows the previous slot in the ring.
        if (index > 0)
            await reads[(index - 1) % reads.Length].ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        await source.ReadExactlyAsync(destination, token).ConfigureAwait(false);
    }

    private static int ChunkCount(long length)
    {
        var maximumLength = Math.BigMul(int.MaxValue, ImageChunkBytes);
        return length < 0 || length > maximumLength
            ? throw new InvalidDataException("Unsupported range image length.")
            : Convert.ToInt32((length + ImageChunkBytes - 1) / ImageChunkBytes);
    }

    private static Memory<byte> Part(byte[][] buffers, long length, int index)
    {
        var remaining = length - Math.BigMul(index, ImageChunkBytes);
        return buffers[index % buffers.Length].AsMemory(0, Convert.ToInt32(Math.Min(remaining, ImageChunkBytes)));
    }

    private static ValueTask ReadPartAsync(Stream source, Memory<byte> part, Task[] reads, int cell, CancellationToken token) =>
        reads.Length == 1 ? source.ReadExactlyAsync(part, token) : new ValueTask(reads[cell]);

    private static async ValueTask EnsureEndAsync(Stream source, byte[] buffer, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (await source.ReadAsync(buffer.AsMemory(0, 1), token).ConfigureAwait(false) != 0)
            throw new InvalidDataException("Trailing bytes after the range export.");
    }

    private static void ReturnBuffers(byte[][] buffers)
    {
        foreach (var buffer in buffers)
        {
            if (buffer != null)
                ArrayPool<byte>.Shared.ReturnCleared(buffer);
        }
    }

    private void RequireParticipant(RangeTransferRecord record, RangeTransferStep step)
    {
        if (_closed || record.Step != step || record.Identity != _fence.Identity || record.Freeze != _fence.Position)
            throw new InvalidDataException("Range record is outside the authorized participant generation.");
    }
}
