using System;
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

        var status = await source.GetStatusAsync(token).ConfigureAwait(false);
        if (request.Ready is not { } ready || ready.Index > status.LastAppliedIndex || status.MemberState == GroupMemberState.Unseeded)
            return default;

        var stage = await source.ReadTargetStageAsync(request.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
        if (stage?.IsTerminal != false || stage.Intent != request.Intent || stage.Ready != ready || stage.SourceFreeze != request.Freeze ||
            request.Sequence < 0 || request.Sequence >= stage.ChunkCount)
            return default;

        var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(source, stage, request.Sequence, token).ConfigureAwait(false);
        return string.Equals(ReplicaTargetStageDigest.Hash(bytes.Span), request.Digest, StringComparison.Ordinal) ? bytes : default;
    }
}
