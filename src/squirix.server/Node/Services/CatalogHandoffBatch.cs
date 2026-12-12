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
    private readonly int _readAhead;

    internal CatalogHandoffBatch(
        Guid cluster,
        ReplicaGroupCommitter metadata,
        CatalogGroupDirectory groups,
        CatalogTransferClaim claim,
        CatalogTransferBatch batch,
        CatalogHandoffPeerClient peers,
        int readAhead = CatalogHandoffChunkWindow.ReadAhead)
    {
        _cluster = cluster;
        _intent = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper);
        _batch = batch;
        _metadata = metadata;
        _groups = groups;
        _peers = peers;
        _readAhead = readAhead;
    }

    internal bool AllowPrecopy { private get; init; } = true;

    internal Task<bool> AdvanceAsync(CancellationToken token) =>
        _batch switch
        {
            { IsAborted: true } => FinishAbortAsync(token),
            { Decision: { } decision } => FinishCommitAsync(decision, token),
            _ => ChooseAsync(token),
        };

    private async Task<bool> ChooseAsync(CancellationToken token)
    {
        var freeze = await PrepareAndFreezeAsync(token).ConfigureAwait(false);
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

    private async Task<HandoffPeerReceipt?> PrepareAndFreezeAsync(CancellationToken token)
    {
        if (AllowPrecopy)
        {
            var first = await SendAsync(HandoffPeerStep.PrepareOrFreeze, token).ConfigureAwait(false);
            if (first is { IsPrecopy: false, Position: not null })
                return first;

            if (first?.IsPrecopy == true)
                await PrecopyTargetAsync(first, token).ConfigureAwait(false);
        }

        return await SendAsync(HandoffPeerStep.FreezeAndProbeEmpty, token).ConfigureAwait(false)
            ?? await SendAsync(HandoffPeerStep.Freeze, token).ConfigureAwait(false);
    }

    private async Task PrecopyTargetAsync(HandoffPeerReceipt source, CancellationToken token)
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(3));
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        try
        {
            await CopyPrecopyAsync(source, attempt.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested && !token.IsCancellationRequested)
        {
            // Provisional bytes never authorize a decision. The ordinary capture can finish this attempt.
        }
    }

    private async Task CopyPrecopyAsync(HandoffPeerReceipt source, CancellationToken token)
    {
        if (source.Freeze == null || source.Ready == null || source.Chunks is <= 0 or > HandoffPrecopy.MaximumChunks)
            return;

        var target = await SendAsync(HandoffPeerStep.BeginPrecopyTarget, token, (source.Freeze, null, null)).ConfigureAwait(false);
        if (target?.IsPrecopy != true || target.Freeze != source.Freeze || target.Ready != null ||
            await MatchesPrefixAsync(source, target, token).ConfigureAwait(false) != true)
            return;

        var copied = await CatalogHandoffChunkWindow.CopyAsync(
            source,
            target,
            (sequence, copyToken) => SendAsync(HandoffPeerStep.ReadPrecopyChunk, copyToken, (source.Freeze, source.Ready, null), sequence),
            (sequence, chunk, copyToken) => SendAsync(HandoffPeerStep.StagePrecopyChunk, copyToken, (source.Freeze, null, null), sequence, bytes: chunk.Bytes),
            token,
            _readAhead).ConfigureAwait(false);
        if (copied)
            _ = await SendAsync(HandoffPeerStep.SealPrecopyTarget, token, (source.Freeze, null, null), source.Chunks, source.Digest).ConfigureAwait(false);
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
        var read = source.IsPrecopy ? HandoffPeerStep.ReadPrecopyChunk : HandoffPeerStep.ReadChunk;
        for (var i = 0; i < target.Chunks; i++)
        {
            var chunk = await SendAsync(read, token, (source.Freeze, source.Ready, null), i).ConfigureAwait(false);
            var hash = CatalogHandoffChunkWindow.VerifiedDigest(chunk, source);
            if (hash == null)
                return null;

            digest = ReplicaTargetStageDigest.Extend(digest, hash);
        }

        return target.Chunks == 0 || string.Equals(digest, target.Digest, StringComparison.Ordinal);
    }

    private async Task<HandoffPeerReceipt?> CopyAsync(HandoffPeerReceipt source, HandoffPeerReceipt prefix, CancellationToken token)
    {
        var reuse = source.CanReusePrecopy || _peers.TargetMayReuseSource(_groups, _intent);
        var copied = await CatalogHandoffChunkWindow.CopyAsync(
            source,
            prefix,
            (sequence, copyToken) => ReadForCopyAsync(source, sequence, reuse, copyToken),
            StageAsync,
            token,
            _readAhead).ConfigureAwait(false);
        return copied
            ? await SendAsync(HandoffPeerStep.SealTarget, token, (source.Freeze, null, null), source.Chunks, source.Digest).ConfigureAwait(false)
            : null;

        async Task<HandoffPeerReceipt?> StageAsync(int sequence, HandoffPeerReceipt chunk, CancellationToken copyToken)
        {
            if (reuse && chunk.Bytes.IsEmpty)
            {
                var local = await StageReusedChunkAsync(source, sequence, chunk.Digest, copyToken).ConfigureAwait(false);
                if (local != null)
                    return local;

                // After a refusal, the remaining reads should fetch bytes directly. The window stages chunks in order.
                reuse = false;
            }

            return await StageForCopyAsync(source, sequence, chunk, copyToken).ConfigureAwait(false);
        }
    }

    private async Task<HandoffPeerReceipt?> ReadForCopyAsync(HandoffPeerReceipt source, int sequence, bool reuse, CancellationToken token)
    {
        (HandoffLogPosition? Freeze, HandoffLogPosition? Ready, HandoffLogPosition? Activation) origin = (source.Freeze, source.Ready, null);
        var digest = reuse ? await SendAsync(HandoffPeerStep.ReadChunkDigest, token, origin, sequence).ConfigureAwait(false) : null;
        return digest ?? await SendAsync(HandoffPeerStep.ReadChunk, token, origin, sequence).ConfigureAwait(false);
    }

    private async Task<HandoffPeerReceipt?> StageReusedChunkAsync(
        HandoffPeerReceipt source, int sequence, string? digest, CancellationToken token)
    {
        (HandoffLogPosition? Freeze, HandoffLogPosition? Ready, HandoffLogPosition? Activation) origin = (source.Freeze, source.Ready, null);
        var precopied = source.CanReusePrecopy
            ? await SendAsync(HandoffPeerStep.StagePrecopiedChunk, token, origin, sequence, digest).ConfigureAwait(false)
            : null;
        return precopied ?? await SendAsync(HandoffPeerStep.StageLocalChunk, token, origin, sequence, digest).ConfigureAwait(false);
    }

    private async Task<HandoffPeerReceipt?> StageForCopyAsync(
        HandoffPeerReceipt source, int sequence, HandoffPeerReceipt chunk, CancellationToken token)
    {
        var bytes = chunk.Bytes;
        if (bytes.IsEmpty)
        {
            var remote = await ReadForCopyAsync(source, sequence, false, token).ConfigureAwait(false);
            if (!string.Equals(CatalogHandoffChunkWindow.VerifiedDigest(remote, source), chunk.Digest, StringComparison.Ordinal))
                return null;

            bytes = remote!.Bytes;
        }

        return await SendAsync(HandoffPeerStep.StageChunk, token, (source.Freeze, null, null), sequence, bytes: bytes).ConfigureAwait(false);
    }

    private async Task<bool> FinishCommitAsync(CatalogTransferDecision decision, CancellationToken token)
    {
        if (_batch.PublishedActivation is { } published)
            return await FinishSourceAsync(decision, published, null, token).ConfigureAwait(false);

        var activation = await ActivateAsync(decision, token).ConfigureAwait(false);
        return activation is { } result && await FinishSourceAsync(decision, result.Applied, result.Chunks, token).ConfigureAwait(false);
    }

    private async Task<(HandoffLogPosition Applied, int Chunks)?> ActivateAsync(CatalogTransferDecision decision, CancellationToken token)
    {
        // A decided image is recoverable on the target even while the source cannot elect a leader.
        var chunks = 0;
        if (!EmptyHandoffCertificate.HasEmptyDigest(decision.ManifestDigest))
        {
            var stage = await SendAsync(HandoffPeerStep.InspectTarget, token).ConfigureAwait(false);
            if (stage?.Ready != decision.Ready || stage.Freeze != decision.Freeze || stage.Chunks <= 0 ||
                !string.Equals(stage.Digest, decision.ManifestDigest, StringComparison.Ordinal))
                return null;

            chunks = stage.Chunks;
        }

        var target = await SendAsync(
            HandoffPeerStep.Activate, token, (decision.Freeze, decision.Ready, null), chunks, decision.ManifestDigest).ConfigureAwait(false);
        if (target?.Position is not { } applied || !applied.Follows(decision.Ready))
            return null;

        return (applied, chunks);
    }

    private async Task<bool> FinishSourceAsync(CatalogTransferDecision decision, HandoffLogPosition applied, int? chunks, CancellationToken token)
    {
        var source = await SendAsync(HandoffPeerStep.InspectSource, token).ConfigureAwait(false);
        if (source == null)
            return await PublishPendingAsync(applied, token).ConfigureAwait(false);

        if (source.Ready == null || source.Freeze != decision.Freeze || (chunks != null && source.Chunks != chunks) ||
            !string.Equals(source.Digest, decision.ManifestDigest, StringComparison.Ordinal))
            return false;

        var retired = await SendAsync(HandoffPeerStep.Retire, token, (decision.Freeze, decision.Ready, applied)).ConfigureAwait(false);
        if (retired?.Position == null)
            return await PublishPendingAsync(applied, token).ConfigureAwait(false);

        var released = await SendAsync(
            HandoffPeerStep.Release, token, (decision.Freeze, source.Ready, null), source.Chunks, source.Digest).ConfigureAwait(false);
        return released?.Position == null
            ? await PublishPendingAsync(applied, token).ConfigureAwait(false)
            : await RecordAsync(CatalogTransferAction.ObserveActivation, token, observation: applied).ConfigureAwait(false);
    }

    private Task<bool> PublishPendingAsync(HandoffLogPosition applied, CancellationToken token) =>
        _batch.PublishedActivation == null
            ? RecordAsync(CatalogTransferAction.PublishActivation, token, observation: applied)
            : Task.FromResult(false);

    private async Task<bool> FinishAbortAsync(CancellationToken token)
    {
        if (await SendAsync(HandoffPeerStep.AbortTarget, token).ConfigureAwait(false) is not { Position: not null })
            return false;

        var cleared = await SendAsync(HandoffPeerStep.AbortSource, token).ConfigureAwait(false);
        return cleared?.Position is { } applied && await RecordAsync(CatalogTransferAction.ObserveAbort, token, observation: applied).ConfigureAwait(false);
    }

    private Task<bool> RecordAsync(
        CatalogTransferAction action, CancellationToken token, CatalogTransferDecision? decision = null, HandoffLogPosition? observation = null)
    {
        var command = new CatalogTransferCommand(action, _intent.Slot, _intent.ClaimIndex, _intent.AttemptIndex, Decision: decision, Observation: observation);
        return _metadata.CommitTransferAsync(_cluster, command, token);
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
                Decision = step is HandoffPeerStep.InspectSource or HandoffPeerStep.InspectTarget ? 0 : _batch.DecisionIndex,
                Sequence = sequence,
                Digest = digest,
                Bytes = bytes,
            },
            token);
}
