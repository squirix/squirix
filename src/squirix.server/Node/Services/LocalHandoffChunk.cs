using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reads a verified local source copy so the target can commit its own independent durable payload.</summary>
internal static class LocalHandoffChunk
{
    internal static async ValueTask<ReadOnlyMemory<byte>> ReadAsync(IFollowerLog source, HandoffPeerRequest request, CancellationToken token)
    {
        if (!string.Equals(source.GroupId, request.Intent.Source.ToString("N"), StringComparison.Ordinal))
            return default;

        try
        {
            var status = await source.GetStatusAsync(token).ConfigureAwait(false);
            if (request.Ready is not { } ready || ready.Index > status.LastAppliedIndex ||
                status is not { Readiness: FollowerLogReadiness.Ready, MemberState: GroupMemberState.Complete })
                return default;

            var stage = await source.ReadTargetStageAsync(request.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
            if (stage?.IsTerminal != false || stage.Intent != request.Intent || stage.Ready != ready || stage.SourceFreeze != request.Freeze)
                return default;

            return await ReplicaHandoffImageReader.ReadReusableChunkAsync(
                source, stage, request.Sequence, (request.Cluster, true, request.Digest), token).ConfigureAwait(false);
        }
        catch (Exception error) when (error is IOException or InvalidDataException or ObjectDisposedException ||
            (error is ArgumentOutOfRangeException range && string.Equals(range.ParamName, "index", StringComparison.Ordinal)))
        {
            // This copy is optional. A competing snapshot installation can retire the sampled WAL boundary.
            token.ThrowIfCancellationRequested();
            return default;
        }
    }
}
