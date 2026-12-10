using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reconciles one immutable interval from committed participant positions.</summary>
internal sealed class CatalogHandoffBatch
{
    private readonly Guid _cluster;
    private readonly HandoffInterval _intent;
    private readonly CatalogTransferBatch _batch;
    private readonly ReplicaGroupCommitter _metadata;
    private readonly CatalogGroupDirectory _groups;
    private readonly CatalogHandoffPeerClient _peers;

    internal CatalogHandoffBatch(
        Guid cluster,
        ReplicaGroupCommitter metadata,
        CatalogGroupDirectory groups,
        CatalogTransferClaim claim,
        CatalogTransferBatch batch,
        CatalogHandoffPeerClient peers)
    {
        _cluster = cluster;
        _intent = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper);
        _batch = batch;
        _metadata = metadata;
        _groups = groups;
        _peers = peers;
    }

    internal Task<bool> AdvanceAsync(CancellationToken token) =>
        _batch switch
        {
            { IsAborted: true } => FinishAbortAsync(token),
            { Decision: { } decision } => FinishCommitAsync(decision, token),
            _ => ChooseAsync(token),
        };

    private async Task<bool> ChooseAsync(CancellationToken token)
    {
        var freeze = await SendAsync(HandoffPeerStep.FreezeAndProbeEmpty, token).ConfigureAwait(false)
            ?? await SendAsync(HandoffPeerStep.Freeze, token).ConfigureAwait(false);
        if (freeze?.Position is not { } barrier)
            return false;

        if (EmptyHandoffCertificate.Matches(freeze, in barrier))
        {
            var targetSeal = await SendAsync(
                HandoffPeerStep.SealTarget, token, (barrier, null, null), digest: ReplicaTargetStageDigest.Empty).ConfigureAwait(false);

            // A conflicting target prefix still needs the ordinary inspection and durable abort handling.
            return EmptyHandoffCertificate.TargetDecision(targetSeal, in barrier) is { } proof
                ? await RecordAsync(CatalogTransferAction.Decide, token, proof).ConfigureAwait(false)
                : await ChooseImageAsync(freeze, barrier, token).ConfigureAwait(false);
        }

        var source = await SendAsync(HandoffPeerStep.Capture, token, (barrier, null, null)).ConfigureAwait(false);
        return source?.Ready == null || source.Freeze != barrier
            ? await AbortIncompleteSourceAsync(token).ConfigureAwait(false)
            : await ChooseImageAsync(source, barrier, token).ConfigureAwait(false);
    }

    private async Task<bool> ChooseImageAsync(HandoffPeerReceipt source, HandoffLogPosition barrier, CancellationToken token)
    {
        var target = await SendAsync(HandoffPeerStep.InspectTarget, token).ConfigureAwait(false);
        if (target == null)
            return false;

        var prefixMatches = await MatchesPrefixAsync(source, target, token).ConfigureAwait(false);
        if (prefixMatches == null)
            return false;

        if (prefixMatches == false)
            return await RecordAsync(CatalogTransferAction.AbortBatch, token).ConfigureAwait(false);

        if (target.Ready == null)
            target = await CopyAsync(source, target, token).ConfigureAwait(false);

        if (target?.Ready is not { } ready || target.Freeze != barrier || target.Chunks != source.Chunks ||
            !string.Equals(target.Digest, source.Digest, StringComparison.Ordinal))
            return false;

        var proof = new CatalogTransferDecision(barrier, ready, target.Digest!);
        return await RecordAsync(CatalogTransferAction.Decide, token, proof).ConfigureAwait(false);
    }

    private async Task<bool> AbortIncompleteSourceAsync(CancellationToken token)
    {
        var retained = await SendAsync(HandoffPeerStep.InspectSource, token).ConfigureAwait(false);
        return retained is { Chunks: > 0, Ready: null } && await RecordAsync(CatalogTransferAction.AbortBatch, token).ConfigureAwait(false);
    }

    private async Task<bool?> MatchesPrefixAsync(HandoffPeerReceipt source, HandoffPeerReceipt target, CancellationToken token)
    {
        if (target.Chunks > source.Chunks || (target.Freeze is { } targetBarrier && targetBarrier != source.Freeze))
            return false;

        if (target.Ready != null)
            return target.Chunks == source.Chunks && string.Equals(target.Digest, source.Digest, StringComparison.Ordinal);

        var digest = ReplicaTargetStageDigest.Empty;
        for (var i = 0; i < target.Chunks; i++)
        {
            var chunk = await SendAsync(HandoffPeerStep.ReadChunk, token, (source.Freeze, source.Ready, null), i).ConfigureAwait(false);
            if (chunk == null)
                return null;

            digest = ReplicaTargetStageDigest.Extend(digest, ReplicaTargetStageDigest.Hash(chunk.Bytes.Span));
        }

        return target.Chunks == 0 || string.Equals(digest, target.Digest, StringComparison.Ordinal);
    }

    private async Task<HandoffPeerReceipt?> CopyAsync(HandoffPeerReceipt source, HandoffPeerReceipt prefix, CancellationToken token)
    {
        var copied = await CatalogHandoffChunkWindow.CopyAsync(
            source,
            prefix,
            (sequence, copyToken) => SendAsync(HandoffPeerStep.ReadChunk, copyToken, (source.Freeze, source.Ready, null), sequence),
            (sequence, bytes, copyToken) => SendAsync(HandoffPeerStep.StageChunk, copyToken, (source.Freeze, null, null), sequence, bytes: bytes),
            token).ConfigureAwait(false);
        return copied
            ? await SendAsync(HandoffPeerStep.SealTarget, token, (source.Freeze, null, null), source.Chunks, source.Digest).ConfigureAwait(false)
            : null;
    }

    private async Task<bool> FinishCommitAsync(CatalogTransferDecision decision, CancellationToken token)
    {
        var source = await SendAsync(HandoffPeerStep.InspectSource, token).ConfigureAwait(false);
        if (source?.Ready == null || source.Freeze != decision.Freeze || !string.Equals(source.Digest, decision.ManifestDigest, StringComparison.Ordinal))
            return false;

        var target = await SendAsync(
            HandoffPeerStep.Activate, token, (decision.Freeze, decision.Ready, null), source.Chunks, decision.ManifestDigest).ConfigureAwait(false);
        if (target?.Position is not { } applied || !applied.Follows(decision.Ready))
            return false;

        var retired = await SendAsync(HandoffPeerStep.Retire, token, (decision.Freeze, decision.Ready, applied)).ConfigureAwait(false);
        if (retired?.Position == null)
            return false;

        var released = await SendAsync(
            HandoffPeerStep.Release, token, (decision.Freeze, source.Ready, null), source.Chunks, source.Digest).ConfigureAwait(false);
        return released?.Position != null && await RecordAsync(CatalogTransferAction.ObserveActivation, token, observation: applied).ConfigureAwait(false);
    }

    private async Task<bool> FinishAbortAsync(CancellationToken token)
    {
        if (await SendAsync(HandoffPeerStep.AbortTarget, token).ConfigureAwait(false) is not { Position: not null })
            return false;

        var cleared = await SendAsync(HandoffPeerStep.AbortSource, token).ConfigureAwait(false);
        return cleared?.Position is { } applied && await RecordAsync(CatalogTransferAction.ObserveAbort, token, observation: applied).ConfigureAwait(false);
    }

    private async Task<bool> RecordAsync(
        CatalogTransferAction action, CancellationToken token, CatalogTransferDecision? decision = null, HandoffLogPosition? observation = null)
    {
        var command = new CatalogTransferCommand(action, _intent.Slot, _intent.ClaimIndex, _intent.AttemptIndex, Decision: decision, Observation: observation);
        _ = await _metadata.CommitCatalogAsync(new CatalogLogCommand(1, _cluster, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: command), token)
            .ConfigureAwait(false);
        return true;
    }

    private Task<HandoffPeerReceipt?> SendAsync(
        HandoffPeerStep step,
        CancellationToken token,
        (HandoffLogPosition? Freeze, HandoffLogPosition? Ready, HandoffLogPosition? Activation) positions = default,
        int sequence = 0,
        string? digest = null,
        ReadOnlyMemory<byte> bytes = default) =>
        _peers.SendAsync(
            _groups,
            new HandoffPeerRequest
            {
                Cluster = _cluster,
                Intent = _intent,
                Step = step,
                Freeze = positions.Freeze,
                Ready = positions.Ready,
                Activation = positions.Activation,
                Decision = step == HandoffPeerStep.InspectSource ? 0 : _batch.DecisionIndex,
                Sequence = sequence,
                Digest = digest,
                Bytes = bytes,
            },
            token);
}
