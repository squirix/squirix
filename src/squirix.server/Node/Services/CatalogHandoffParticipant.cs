using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Runs handoff steps only for authenticated catalog voters and the locally committed exact interval.</summary>
internal sealed partial class CatalogHandoffParticipant : IHandoffPeerHandler, IRangeHandoffHandler, IDisposable
{
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly CatalogHandoffEvents _events;
    private readonly CatalogHandoffLoad _load;

    internal CatalogHandoffParticipant(
        CatalogHostState catalog, ReplicaGroupCommitters committers, CatalogHandoffEvents events, CatalogHandoffLoad load)
    {
        _catalog = catalog;
        _committers = committers;
        _events = events;
        _load = load;
    }

    public async Task<HandoffPeerReceipt?> ExecuteAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken)
    {
        if (_catalog.Manifest.Version == GenesisManifest.RangeVersion)
            return null;

        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Only metadata voters can request slot handoff actions.");

        if (!await HasCurrentClaimAsync(peer, request, cancellationToken).ConfigureAwait(false))
            return null;

        var owner = request.ForSource ? request.Intent.Source : request.Intent.Target;
        var local = _committers.FindAuthorized(owner.ToString("N"));
        if (local == null || !local.Registry.TryGetLog(local.GroupId, out var log))
            return null;

        var executing = request.ForSource
            ? SourceAsync(local, log, request, _load, cancellationToken)
            : TargetAsync(local, log, request, _load, cancellationToken);
        var receipt = await executing.ConfigureAwait(false);
        if (receipt is { Position: not null, IsPrecopy: false } && ObservedPhase(request.Step) is { } phase)
            _events.Observe(request.Intent, phase);

        return receipt;
    }

    private static string? ObservedPhase(HandoffPeerStep step) => step switch
    {
        HandoffPeerStep.Freeze or HandoffPeerStep.FreezeAndProbeEmpty or HandoffPeerStep.PrepareOrFreeze => "frozen",
        HandoffPeerStep.SealTarget => "target-ready",
        HandoffPeerStep.Activate => "target-applied",
        HandoffPeerStep.Retire => "source-retired",
        HandoffPeerStep.Release => "source-released",
        _ => null,
    };

    private static bool NamesCurrentClaim(CatalogCheckpoint catalog, HandoffPeerRequest request)
    {
        var claim = CatalogTransferLedger.Find(catalog.Transfers, request.Intent.Slot);
        return request.Step == HandoffPeerStep.Plan
            ? claim is { Batch: null } && claim.Owns(request.Intent)
            : claim?.Names(request.Intent) == true;
    }

    private static async Task<HandoffPeerReceipt?> SourceAsync(
        ReplicaGroupCommitter local, IFollowerLog log, HandoffPeerRequest request, CatalogHandoffLoad load, CancellationToken token)
    {
        switch (request.Step)
        {
            case HandoffPeerStep.Plan:
                return await load.PlanAsync(local, log, request, token).ConfigureAwait(false);
            case HandoffPeerStep.InspectSource:
                return Receipt(await InspectAsync(log, request.Intent, token).ConfigureAwait(false)) ?? new HandoffPeerReceipt();
            case HandoffPeerStep.Freeze:
            case HandoffPeerStep.FreezeAndProbeEmpty:
                return await FreezeAsync(local, request, token).ConfigureAwait(false);
            case HandoffPeerStep.PrepareOrFreeze:
                var provisional = await load.PrecopyAsync(local, log, request, token).ConfigureAwait(false);
                return Receipt(provisional) ?? await FreezeAsync(local, request, token).ConfigureAwait(false);
            case HandoffPeerStep.Capture:
                var freeze = Source(request, ReplicaSourceHandoffAction.Freeze) with { Position = request.Freeze!.Value };
                var replay = await ReplicaSourceImageCopy.LoadPrecopyAsync(local, freeze, token).ConfigureAwait(false);
                return Receipt(await local.SourceImageCopy!.CaptureAsync(local, freeze, token, replay).ConfigureAwait(false), reuse: replay != null);
            case HandoffPeerStep.ReadChunk:
            case HandoffPeerStep.ReadChunkDigest:
            case HandoffPeerStep.ReadPrecopyChunk:
                return await ReadChunkAsync(log, request, token).ConfigureAwait(false);
            case HandoffPeerStep.Retire:
                return await FinishSourceAsync(local, request, ReplicaSourceHandoffAction.Retire, token).ConfigureAwait(false);
            case HandoffPeerStep.Release:
                return Receipt(await local.CommitSourceImageAsync(Stage(request, ReplicaTargetStageAction.ReleaseSource), token).ConfigureAwait(false));
            case HandoffPeerStep.AbortSource:
                var cleared = await local.CommitSourceImageAsync(Stage(request, ReplicaTargetStageAction.Abort), token).ConfigureAwait(false);
                cleared ??= await InspectAsync(log, request.Intent, token).ConfigureAwait(false);
                return cleared?.AbortIndex == request.Decision
                    ? await FinishSourceAsync(local, request, ReplicaSourceHandoffAction.Abort, token).ConfigureAwait(false)
                    : null;
            case HandoffPeerStep.StageChunk:
            case HandoffPeerStep.StageLocalChunk:
            case HandoffPeerStep.BeginPrecopyTarget:
            case HandoffPeerStep.StagePrecopyChunk:
            case HandoffPeerStep.SealPrecopyTarget:
            case HandoffPeerStep.StagePrecopiedChunk:
            case HandoffPeerStep.SealTarget:
            case HandoffPeerStep.Activate:
            case HandoffPeerStep.AbortTarget:
            case HandoffPeerStep.InspectTarget:
                return null;
            default:
                throw new ArgumentOutOfRangeException(nameof(request), request.Step, "Unknown handoff participant action.");
        }
    }

    private static async Task<HandoffPeerReceipt?> TargetAsync(
        ReplicaGroupCommitter local, IFollowerLog log, HandoffPeerRequest request, CatalogHandoffLoad load, CancellationToken token)
    {
        switch (request.Step)
        {
            case HandoffPeerStep.InspectTarget:
                return Receipt(await InspectAsync(log, request.Intent, token).ConfigureAwait(false)) ?? new HandoffPeerReceipt();
            case HandoffPeerStep.StageChunk:
                return Receipt(await local.CommitTargetStageAsync(Stage(request, ReplicaTargetStageAction.Chunk), token).ConfigureAwait(false));
            case HandoffPeerStep.StageLocalChunk:
                return await StageLocalChunkAsync(local, request, token).ConfigureAwait(false);
            case HandoffPeerStep.BeginPrecopyTarget:
                return Receipt(await load.StagePrecopyAsync(local, Stage(request, ReplicaTargetStageAction.BeginPrecopy), token).ConfigureAwait(false));
            case HandoffPeerStep.StagePrecopyChunk:
                return Receipt(await load.StagePrecopyAsync(local, Stage(request, ReplicaTargetStageAction.PrecopyChunk), token).ConfigureAwait(false));
            case HandoffPeerStep.SealPrecopyTarget:
                return Receipt(await load.StagePrecopyAsync(local, Stage(request, ReplicaTargetStageAction.PrecopySeal), token).ConfigureAwait(false));
            case HandoffPeerStep.StagePrecopiedChunk:
                return await StagePrecopiedAsync(local, log, request, token).ConfigureAwait(false);
            case HandoffPeerStep.SealTarget:
                var sealedStage = await local.CommitTargetStageAsync(Stage(request, ReplicaTargetStageAction.Seal), token).ConfigureAwait(false);
                sealedStage ??= await InspectAsync(log, request.Intent, token).ConfigureAwait(false);
                var matches = sealedStage?.Ready != null && sealedStage.ChunkCount == request.Sequence && sealedStage.SourceFreeze == request.Freeze &&
                              string.Equals(sealedStage.Digest, request.Digest, StringComparison.Ordinal);
                return matches ? Receipt(sealedStage) : null;
            case HandoffPeerStep.Activate:
                return Receipt(await local.CommitTargetStageAsync(Stage(request, ReplicaTargetStageAction.Activate), token).ConfigureAwait(false));
            case HandoffPeerStep.AbortTarget:
                var aborted = await local.CommitTargetStageAsync(Stage(request, ReplicaTargetStageAction.Abort), token).ConfigureAwait(false);
                aborted ??= await InspectAsync(log, request.Intent, token).ConfigureAwait(false);
                return aborted?.AbortIndex == request.Decision ? Receipt(aborted) : null;
            case HandoffPeerStep.Plan:
            case HandoffPeerStep.InspectSource:
            case HandoffPeerStep.Freeze:
            case HandoffPeerStep.FreezeAndProbeEmpty:
            case HandoffPeerStep.Capture:
            case HandoffPeerStep.ReadChunk:
            case HandoffPeerStep.ReadChunkDigest:
            case HandoffPeerStep.ReadPrecopyChunk:
            case HandoffPeerStep.PrepareOrFreeze:
            case HandoffPeerStep.Retire:
            case HandoffPeerStep.Release:
            case HandoffPeerStep.AbortSource:
                return null;
            default:
                throw new ArgumentOutOfRangeException(nameof(request), request.Step, "Unknown handoff participant action.");
        }
    }

    private static async Task<HandoffPeerReceipt?> FreezeAsync(ReplicaGroupCommitter local, HandoffPeerRequest request, CancellationToken token)
    {
        var command = Source(request, ReplicaSourceHandoffAction.Freeze);
        var position = await local.CommitSourceHandoffAsync(command, token).ConfigureAwait(false);
        if (position is not { } fence || request.Step == HandoffPeerStep.Freeze)
            return Receipt(position);

        var sealedImage = await local.SourceImageCopy!.CaptureEmptyAsync(local, command with { Position = fence }, token).ConfigureAwait(false);
        return Receipt(sealedImage, fence) ?? Receipt(position);
    }

    private static async Task<HandoffPeerReceipt?> FinishSourceAsync(
        ReplicaGroupCommitter local, HandoffPeerRequest request, ReplicaSourceHandoffAction action, CancellationToken token)
    {
        var position = await local.CommitSourceHandoffAsync(Source(request, action), token).ConfigureAwait(false);
        if (position != null)
            return Receipt(position);

        var history = local.Applier.SourceAuthority!.Read(request.Intent.Slot);
        if (history is not { Frozen: null } || history.Epoch != request.Intent.Epoch || history.AttemptIndex != request.Intent.AttemptIndex)
            return null;

        var retired = history.RetiredUpper == request.Intent.Upper && history.RetiredAll == (request.Intent.Upper == null);
        return retired == (action == ReplicaSourceHandoffAction.Retire) ? Receipt(history.LastPosition) : null;
    }

    private static async Task<HandoffPeerReceipt?> ReadChunkAsync(IFollowerLog log, HandoffPeerRequest request, CancellationToken token)
    {
        var stage = request.Step == HandoffPeerStep.ReadPrecopyChunk
            ? await InspectPrecopyAsync(log, request.Intent, token).ConfigureAwait(false)
            : await InspectAsync(log, request.Intent, token).ConfigureAwait(false);
        if (stage?.IsTerminal != false || stage.Ready != request.Ready || stage.SourceFreeze != request.Freeze || request.Sequence >= stage.ChunkCount)
            return null;

        var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(log, stage, request.Sequence, token).ConfigureAwait(false);
        return request.Step == HandoffPeerStep.ReadChunkDigest
            ? new HandoffPeerReceipt { Position = stage.Ready, Freeze = stage.SourceFreeze, Digest = ReplicaTargetStageDigest.Hash(bytes.Span) }
            : new HandoffPeerReceipt { Position = stage.Ready, Freeze = stage.SourceFreeze, Bytes = bytes };
    }

    private static async Task<HandoffPeerReceipt?> StageLocalChunkAsync(
        ReplicaGroupCommitter target, HandoffPeerRequest request, CancellationToken token)
    {
        if (!target.Registry.TryGetLog(request.Intent.Source.ToString("N"), out var source))
            return null;

        var bytes = await LocalHandoffChunk.ReadAsync(source, request, token).ConfigureAwait(false);
        if (bytes.IsEmpty)
            return null;

        var command = Stage(request, ReplicaTargetStageAction.Chunk) with { Payload = bytes, Digest = null, SealedAt = null };
        return Receipt(await target.CommitTargetStageAsync(command, token).ConfigureAwait(false));
    }

    private static async Task<HandoffPeerReceipt?> StagePrecopiedAsync(
        ReplicaGroupCommitter target, IFollowerLog log, HandoffPeerRequest request, CancellationToken token)
    {
        var bytes = await PrecopiedHandoffChunk.ReadAsync(log, request, token).ConfigureAwait(false);
        if (bytes.IsEmpty)
            return null;

        var chunk = Stage(request, ReplicaTargetStageAction.Chunk) with { Payload = bytes, Digest = null };
        return Receipt(await target.CommitTargetStageAsync(chunk, token).ConfigureAwait(false));
    }

    private static async Task<ReplicaTargetStageState?> InspectPrecopyAsync(IFollowerLog log, HandoffInterval intent, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var stage = await log.ReadPrecopyStageAsync(intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
        return stage?.Intent == intent ? stage : null;
    }

    private static async Task<ReplicaTargetStageState?> InspectAsync(IFollowerLog log, HandoffInterval intent, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var stage = await log.ReadTargetStageAsync(intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
        return stage?.Intent == intent ? stage : null;
    }

    private static ReplicaSourceHandoffRecord Source(HandoffPeerRequest request, ReplicaSourceHandoffAction action) =>
        new(
            1,
            request.Cluster,
            default,
            action,
            request.Intent,
            request.Decision,
            action == ReplicaSourceHandoffAction.Retire ? request.Freeze : null,
            request.Ready,
            request.Activation);

    private static ReplicaTargetStageRecord Stage(HandoffPeerRequest request, ReplicaTargetStageAction action) =>
        new(
            1,
            request.Cluster,
            default,
            action,
            request.Intent,
            request.Freeze,
            request.Sequence,
            request.Bytes,
            request.Digest is { Length: > 0 } ? request.Digest : null,
            action == ReplicaTargetStageAction.Abort ? request.Decision : 0,
            action is ReplicaTargetStageAction.Activate or ReplicaTargetStageAction.ReleaseSource ? request.Decision : 0,
            request.Ready);

    private static HandoffPeerReceipt? Receipt(HandoffLogPosition? position) =>
        position is { } value ? new HandoffPeerReceipt { Position = value } : null;

    private static HandoffPeerReceipt? Receipt(ReplicaTargetStageState? staged, HandoffLogPosition? position = null, bool reuse = false) =>
        staged == null
            ? null
            : new HandoffPeerReceipt
            {
                Position = position ?? staged.LastPosition,
                Ready = staged.Ready,
                Freeze = staged.SourceFreeze,
                Chunks = staged.ChunkCount,
                Digest = staged.Digest,
                IsPrecopy = staged.IsPrecopy,
                CanReusePrecopy = reuse,
            };

    private async ValueTask<bool> HasCurrentClaimAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken)
    {
        var catalog = _catalog.Current;
        if (catalog?.ClusterId != request.Cluster)
            return false;

        // An authenticated hint only wakes the normal mirror fetch. Never authorize a step from the hint.
        var required = Math.Max(request.Decision, Math.Max(request.Intent.ClaimIndex, request.Intent.AttemptIndex));
        if (catalog.Revision < required)
        {
            var participant = request.ForSource ? request.Intent.Source : request.Intent.Target;
            if (_committers.FindAuthorized(participant.ToString("N")) is not { } leader)
                return false;

            if (_catalog.Joined != null)
                _catalog.MirrorRefresh.Notify();

            using var bound = new TimedCancellation(TimeSpan.FromMilliseconds(100), leader.Clock, cancellationToken);
            try
            {
                await _catalog.PublishedRevision.WaitAsync(required, bound.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (bound.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                return false;
            }

            catalog = _catalog.Current;
            if (catalog?.ClusterId != request.Cluster || catalog.Revision < required || !_catalog.IsMetadataVoter(peer))
                return false;
        }

        return NamesCurrentClaim(catalog, request);
    }
}
