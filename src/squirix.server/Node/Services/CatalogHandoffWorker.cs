using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Advances rebalance work only while this host has committed metadata leadership.</summary>
internal sealed class CatalogHandoffWorker : NodeWorkerBase
{
    private static readonly TimeSpan Idle = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan PendingRetry = TimeSpan.FromMilliseconds(25);

    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly CatalogHandoffPeerClient _peers;
    private readonly TimeProvider _clock;
    private readonly CatalogHandoffEvents _events;

    internal CatalogHandoffWorker(
        CatalogHostState catalog, ReplicaGroupCommitters committers, CatalogHandoffPeerClient peers, TimeProvider clock, CatalogHandoffEvents events)
    {
        _catalog = catalog;
        _committers = committers;
        _peers = peers;
        _clock = clock;
        _events = events;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (!await TryProgressAsync(stoppingToken).ConfigureAwait(false))
                {
                    var retry = _catalog.Current is { Transfers.IsEmpty: false } ? PendingRetry : Idle;
                    await Task.Delay(retry, _clock, stoppingToken).ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // The host stopped this worker.
        }
    }

    private static async Task CommitAsync(ReplicaGroupCommitter metadata, Guid cluster, CatalogTransferCommand command, CancellationToken token)
    {
        _ = await metadata.CommitCatalogAsync(new CatalogLogCommand(1, cluster, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: command), token)
            .ConfigureAwait(false);
    }

    private static CatalogSlotMove? FindMove(CatalogCheckpoint catalog)
    {
        var eligible = ImmutableArray.CreateBuilder<Guid>();
        foreach (var group in catalog.Groups!.Placements)
        {
            if (group.Proof == null || group.Learner is { Promotion: null })
                return null;

            eligible.Add(group.Plan.GroupId);
        }

        if (eligible.Count <= 3)
            return null;

        var proposed = catalog.Slots!.PlanMoves(eligible.DrainToImmutable(), [], 1);
        return proposed.IsEmpty ? null : proposed[0];
    }

    private async Task<bool> TryProgressAsync(CancellationToken stoppingToken)
    {
        if (_catalog.Current is not { Groups.Placements.Length: > 3, Slots: not null } view ||
            _committers.FindAuthorized(CatalogLogCommand.GroupId) is not { Tenure: { Authorized: true } tenure } metadata)
            return false;

        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, tenure.Token);
        try
        {
            return await AdvanceAsync(metadata, view, attempt.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (tenure.Token.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception error) when (error is IOException or
            ServerCallException { StatusCode: FrameStatus.Unavailable or FrameStatus.FailedPrecondition } or
            SquirixException { Code: SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests })
        {
            return false;
        }
    }

    private async Task<bool> AdvanceAsync(ReplicaGroupCommitter metadata, CatalogCheckpoint catalog, CancellationToken token)
    {
        if (catalog.Transfers.IsEmpty)
        {
            if (FindMove(catalog) is not { } move)
                return false;

            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, move.Slot, 0, 0, move.Source, move.Target, move.Epoch);
            await CommitAsync(metadata, catalog.ClusterId, claim, token).ConfigureAwait(false);
            return true;
        }

        var current = catalog.Transfers[0];
        if (current.Batch is { } batch)
        {
            var advanced = await new CatalogHandoffBatch(catalog.ClusterId, metadata, catalog.Groups!, current, batch, _peers).AdvanceAsync(token)
                .ConfigureAwait(false);
            if (advanced && (batch.Decision != null || batch.IsAborted))
            {
                var finished = new HandoffInterval(current.Slot, current.Source, current.Target, current.Epoch, current.ClaimIndex, batch.AttemptIndex, current.Cursor, batch.Upper);
                _events.Observe(finished, batch.IsAborted ? "aborted" : "activated");
            }

            return advanced;
        }

        var interval = new HandoffInterval(current.Slot, current.Source, current.Target, current.Epoch, current.ClaimIndex, 0, current.Cursor, null);
        var bounds = await _peers.SendAsync(catalog.Groups!, new HandoffPeerRequest { Cluster = catalog.ClusterId, Intent = interval, Step = HandoffPeerStep.Plan }, token)
            .ConfigureAwait(false);
        if (bounds == null)
            return false;

        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, interval.Slot, interval.ClaimIndex, 0, Upper: bounds.Boundary, CursorIndex: current.CursorIndex);
        await CommitAsync(metadata, catalog.ClusterId, begin, token).ConfigureAwait(false);
        return true;
    }
}
