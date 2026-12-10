using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Overlaps reads from a sealed image with in-order durable staging at its target.</summary>
internal static class CatalogHandoffChunkWindow
{
    /// <summary>The number of reads allowed alongside the chunk being staged.</summary>
    internal const int ReadAhead = 3;

    internal static async Task<bool> CopyAsync(
        HandoffPeerReceipt source,
        HandoffPeerReceipt prefix,
        Func<int, CancellationToken, Task<HandoffPeerReceipt?>> read,
        Func<int, ReadOnlyMemory<byte>, CancellationToken, Task<HandoffPeerReceipt?>> stage,
        CancellationToken token)
    {
        var remaining = source.Chunks - prefix.Chunks;
        var digest = prefix.Chunks == 0 ? ReplicaTargetStageDigest.Empty : prefix.Digest!;
        if (remaining <= 0)
            return remaining == 0 && string.Equals(digest, source.Digest, StringComparison.Ordinal);

        using var copy = CancellationTokenSource.CreateLinkedTokenSource(token);
        var reads = new Task<HandoffPeerReceipt?>[Math.Min(ReadAhead, remaining)];
        var started = 0;
        try
        {
            for (; started < reads.Length; started++)
                reads[started] = read(prefix.Chunks + started, copy.Token);

            for (var offset = 0; offset < remaining; offset++)
            {
                var cell = offset % reads.Length;
                var chunk = await reads[cell].ConfigureAwait(false);
                if (chunk?.Bytes.IsEmpty != false || chunk.Freeze != source.Freeze || chunk.Position != source.Ready)
                    return false;

                if (offset < remaining - reads.Length)
                    reads[cell] = read(prefix.Chunks + offset + reads.Length, copy.Token);

                var sequence = prefix.Chunks + offset;
                digest = ReplicaTargetStageDigest.Extend(digest, ReplicaTargetStageDigest.Hash(chunk.Bytes.Span));
                var durable = await stage(sequence, chunk.Bytes, copy.Token).ConfigureAwait(false);
                if (!Acknowledges(durable, source, sequence, digest))
                    return false;
            }

            return string.Equals(digest, source.Digest, StringComparison.Ordinal);
        }
        finally
        {
            await copy.CancelAsync().ConfigureAwait(false);
            Task drain = Task.WhenAll(reads.AsSpan(0, started));
            await drain.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private static bool Acknowledges(HandoffPeerReceipt? stage, HandoffPeerReceipt source, int sequence, string digest) =>
        stage?.Position is { } position && position.IsValid() && stage.Freeze == source.Freeze && stage.Chunks == sequence + 1 &&
        string.Equals(stage.Digest, digest, StringComparison.Ordinal);
}
