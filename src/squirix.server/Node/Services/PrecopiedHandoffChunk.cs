using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reads provisional bytes only when they exactly match a chunk of the authorized final source image.</summary>
internal static class PrecopiedHandoffChunk
{
    internal static async ValueTask<ReadOnlyMemory<byte>> ReadAsync(IFollowerLog log, HandoffPeerRequest request, CancellationToken token)
    {
        try
        {
            var status = await log.GetStatusAsync(token).ConfigureAwait(false);
            var stage = await log.ReadPrecopyStageAsync(request.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
            if (stage?.Intent != request.Intent || stage.Ready == null || stage.SourceFreeze is not { } anchor || request.Freeze?.Follows(in anchor) != true)
                return default;

            for (var i = 0; i < stage.PrecopyDigests.Count; i++)
            {
                if (string.Equals(stage.PrecopyDigests[i], request.Digest, StringComparison.Ordinal))
                {
                    return await ReplicaHandoffImageReader.ReadReusableChunkAsync(
                        log, stage, i, (request.Cluster, false, request.Digest), token).ConfigureAwait(false);
                }
            }

            return default;
        }
        catch (Exception error) when (error is IOException or InvalidDataException or ObjectDisposedException ||
            (error is ArgumentOutOfRangeException range && string.Equals(range.ParamName, "index", StringComparison.Ordinal)))
        {
            token.ThrowIfCancellationRequested();
            return default;
        }
    }
}
