using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    internal async Task<RangeGeometryRecord> AdvanceGeometryAsync(CatalogHostState catalog, RangeDecision proof, CancellationToken token)
    {
        if (catalog.Manifest.Version != GenesisManifest.RangeVersion || proof.Change.IsTransfer || proof.Released != 0 ||
            proof.Change.Parents.IsDefaultOrEmpty)
            throw ServerOpContract.SlotTransferInProgress();

        var request = new RangeGeometryFrame
        {
            Cluster = catalog.Manifest.ClusterId, Group = proof.Change.Parents[0].Owner, Attempt = proof.Change.Attempt,
            Reservation = proof.Reservation, Decision = proof.Decision, Published = proof.Published,
        };
        var state = catalog.Current;
        if (!Current(state) || state?.Groups?.FindPlacement(request.Group) is not { } placement)
            throw ServerOpContract.SlotTransferInProgress();

        string? contacted = null;
        if (_leaders.TryGetLeader(placement.StorageId, out var hint) && placement.EffectiveVoters.AsSpan().Contains(hint.NodeId))
        {
            contacted = hint.NodeId;
            if (await TryOwnerAsync(contacted).ConfigureAwait(false) is { } first)
                return first;
        }

        foreach (var voter in placement.EffectiveVoters)
        {
            if (voter != contacted && await TryOwnerAsync(voter).ConfigureAwait(false) is { } record)
                return record;
        }

        throw ServerOpContract.SlotTransferInProgress();

        bool Current(CatalogCheckpoint? view) => catalog.IsMetadataVoter(_self) && request.Find(view) is { } current &&
            current.Change.SameAs(proof.Change) && (current with { Change = proof.Change }) == proof;

        async Task<RangeGeometryRecord?> TryOwnerAsync(string node)
        {
            token.ThrowIfCancellationRequested();
            if (!Current(catalog.Current))
                throw ServerOpContract.SlotTransferInProgress();

            var reply = await ContactGeometryAsync(node, request, token).ConfigureAwait(false);
            if (reply == null)
                return null;

            var latest = catalog.Current;
            if (!Current(latest) || latest?.Groups?.FindPlacement(request.Group) is not { } updated ||
                !updated.EffectiveVoters.AsSpan().Contains(node) || !MatchesGeometry(request, proof, reply))
                throw ServerOpContract.SlotTransferInProgress();

            return reply.Record;
        }
    }

    internal static bool MatchesGeometry(RangeGeometryFrame request, RangeDecision proof, RangeGeometryFrame reply) =>
        request.IsRequest && !proof.Change.IsTransfer && proof.Released == 0 &&
        reply.Cluster == request.Cluster && reply.Group == request.Group && reply.Attempt == request.Attempt &&
        reply.Reservation == request.Reservation && reply.Decision == request.Decision && reply.Published == request.Published &&
        reply.Decision == proof.Decision && reply.Published == proof.Published &&
        reply.Record is { } item && item.Cluster == request.Cluster && item.Group == request.Group &&
        item.Change.Attempt == request.Attempt && item.Reservation == request.Reservation &&
        item.Position.IsValid() && item.Position.Term <= reply.Term && item.Step == RangeGeometryDriver.Expected(proof) &&
        RangeParticipant.MatchesGeometry(proof, item) && (proof.Applied == null || item.Position.Follows(proof.Applied.Value));

    private async Task<RangeGeometryFrame?> ContactGeometryAsync(string node, RangeGeometryFrame request, CancellationToken token)
    {
        using var budget = new CancellationTokenSource(ShortBudget, _clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        try
        {
            if (node == _self)
                return _local is IRangeGeometryHandler handler
                    ? await handler.ExecuteGeometryAsync(node, request, attempt.Token).ConfigureAwait(false) : null;

            using var channel = _peers.LeaseChannel(node, attempt.Token);
            return await channel.Client.SendAsync(PeerOperation.RangeGeometry, request, RangeGeometryFrame.Parser, channel.Token).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition or FrameStatus.DeadlineExceeded)
        {
            return null;
        }
        catch (ServerCallException error) when (error.StatusCode == FrameStatus.ResourceExhausted &&
            string.Equals(error.FindTrailer(StaleOwnerMarkers.ErrorCodeMetadataKey), SquirixErrorMapper.ToPublicCode(SquirixErrorCode.TooManyRequests), StringComparison.Ordinal))
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is IOException or SocketException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }
}
