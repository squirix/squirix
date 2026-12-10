using System;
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
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var stage = await log.ReadPrecopyStageAsync(request.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
        if (stage?.Intent != request.Intent || stage.Ready == null || stage.SourceFreeze is not { } anchor || request.Freeze?.Follows(in anchor) != true)
            return default;

        // Hash lookup is bounded by the provisional chunk count, independent of the final image size.
        for (var i = 0; i < stage.PrecopyDigests.Count; i++)
        {
            if (!string.Equals(stage.PrecopyDigests[i], request.Digest, StringComparison.Ordinal))
                continue;

            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(log, stage, i, token).ConfigureAwait(false);
            return string.Equals(ReplicaTargetStageDigest.Hash(bytes.Span), request.Digest, StringComparison.Ordinal) ? bytes : default;
        }

        return default;
    }
}
