using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    internal static bool MatchesGeometry(RangeGeometryFrame request, RangeDecision proof, RangeGeometryFrame reply) => request.IsRequest && !proof.Change.IsTransfer &&
                                                                                                                       proof.Released == 0 && reply.Cluster == request.Cluster &&
                                                                                                                       reply.Group == request.Group &&
                                                                                                                       reply.Attempt == request.Attempt &&
                                                                                                                       reply.Reservation == request.Reservation &&
                                                                                                                       reply.Decision == request.Decision &&
                                                                                                                       reply.Published == request.Published &&
                                                                                                                       reply.Decision == proof.Decision &&
                                                                                                                       reply.Published == proof.Published &&
                                                                                                                       reply.Record is { } item &&
                                                                                                                       item.Cluster == request.Cluster &&
                                                                                                                       item.Group == request.Group &&
                                                                                                                       item.Change.Attempt == request.Attempt &&
                                                                                                                       item.Reservation == request.Reservation &&
                                                                                                                       item.Position.IsValid() &&
                                                                                                                       item.Position.Term <= reply.Term &&
                                                                                                                       item.Step == RangeGeometryDriver.Expected(proof) &&
                                                                                                                       RangeParticipant.Geometry.MatchesGeometry(proof, item) &&
                                                                                                                       (proof.Applied == null ||
                                                                                                                           item.Position.Follows(proof.Applied.Value));

    internal async Task<RangeGeometryRecord> AdvanceGeometryAsync(CatalogHostState catalog, RangeDecision proof, CancellationToken token)
    {
        if (catalog.Manifest.Version != GenesisManifest.RangeVersion || proof.Change.IsTransfer || proof.Released != 0 || proof.Change.Parents.IsDefaultOrEmpty)
            throw ServerOpContract.SlotTransferInProgress();

        var request = new RangeGeometryFrame
        {
            Cluster = catalog.Manifest.ClusterId,
            Group = proof.Change.Parents[0].Owner,
            Attempt = proof.Change.Attempt,
            Reservation = proof.Reservation,
            Decision = proof.Decision,
            Published = proof.Published,
        };
        var state = catalog.Current;
        if (!CurrentGeometry(catalog, request, proof, state) || state?.Groups?.FindPlacement(request.Group) is not { } placement)
            throw ServerOpContract.SlotTransferInProgress();

        string? contacted = null;
        if (_leaders.TryGetLeader(placement.StorageId, out var hint) && placement.EffectiveVoters.AsSpan().Contains(hint.NodeId))
        {
            contacted = hint.NodeId;
            if (await ContactGeometryAsync(catalog, request, proof, contacted, token).ConfigureAwait(false) is { } first)
                return first;
        }

        foreach (var voter in placement.EffectiveVoters)
        {
            if (!string.Equals(voter, contacted, StringComparison.Ordinal) && await ContactGeometryAsync(catalog, request, proof, voter, token).ConfigureAwait(false) is { } record)
                return record;
        }

        throw ServerOpContract.SlotTransferInProgress();
    }

    private async Task<T?> ContactControlAsync<T>(
        string node,
        PeerOperation operation,
        T request,
        WireParser<T> parser,
        Func<IRangeHandoffHandler, string, T, CancellationToken, Task<T?>> local,
        CancellationToken token)
        where T : WireMessage
    {
        using var budget = new CancellationTokenSource(ShortBudget, _clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        try
        {
            if (string.Equals(node, _self, StringComparison.Ordinal))
                return await local(_local, node, request, attempt.Token).ConfigureAwait(false);

            using var channel = _peers.LeaseChannel(node, attempt.Token);
            return await channel.Client.SendAsync(operation, request, parser, channel.Token).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (

            // A voter with an older membership can deny the new metadata leader. Never count a denial as proof.
            error.StatusCode is FrameStatus.PermissionDenied or FrameStatus.Unavailable or FrameStatus.FailedPrecondition or FrameStatus.DeadlineExceeded)
        {
            return null;
        }
        catch (ServerCallException error) when (error.StatusCode == FrameStatus.ResourceExhausted && string.Equals(
                                                    error.FindTrailer(StaleOwnerMarkers.ErrorCodeMetadataKey),
                                                    SquirixErrorMapper.ToPublicCode(SquirixErrorCode.TooManyRequests),
                                                    StringComparison.Ordinal))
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

    private async Task<RangeGeometryRecord?> ContactGeometryAsync(CatalogHostState catalog, RangeGeometryFrame request, RangeDecision proof, string node, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (!CurrentGeometry(catalog, request, proof, catalog.Current))
            throw ServerOpContract.SlotTransferInProgress();

        var reply = await ContactControlAsync(
            node,
            PeerOperation.RangeGeometry,
            request,
            RangeGeometryFrame.Parser,
            static (local, target, frame, ct) => local is IRangeGeometryHandler handler
                ? handler.ExecuteGeometryAsync(target, frame, ct)
                : Task.FromResult<RangeGeometryFrame?>(null),
            token).ConfigureAwait(false);
        if (reply == null)
            return null;

        var latest = catalog.Current;
        if (!CurrentGeometry(catalog, request, proof, latest) || latest?.Groups?.FindPlacement(request.Group) is not { } updated ||
            !updated.EffectiveVoters.AsSpan().Contains(node) || !MatchesGeometry(request, proof, reply))
            throw ServerOpContract.SlotTransferInProgress();

        if (RangeGeometryDriver.NeedsSplitCheck(latest, proof))
        {
            if (reply.Separable == null)
                throw ServerOpContract.SlotTransferInProgress();
            if (reply.Separable == false)
                throw new RangeGeometryDriver.IndivisibleException();
        }

        return reply.Record;
    }

    private bool CurrentGeometry(CatalogHostState catalog, RangeGeometryFrame request, RangeDecision proof, CatalogCheckpoint? view) =>
        catalog.IsMetadataVoter(_self) && request.Find(view) is { } current && current.Change.SameAs(proof.Change) && current with { Change = proof.Change } == proof;
}
