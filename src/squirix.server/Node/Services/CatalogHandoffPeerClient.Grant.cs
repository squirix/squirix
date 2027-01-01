using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    internal async Task<RangeGrantResult> AdvanceGrantAsync(CatalogHostState catalog, RangeGrantDecision proof, CancellationToken token)
    {
        if (catalog.Manifest.Version != GenesisManifest.RangeVersion || proof.Released != null)
            throw ServerOpContract.SlotTransferInProgress();

        var request = new RangeGrantFrame
        {
            Cluster = catalog.Manifest.ClusterId,
            Group = proof.NextGroup,
            Attempt = proof.Intent.Attempt,
            Reservation = proof.Reservation.Index,
            Decision = proof.Decision?.Index ?? 0,
            CreditedAt = proof.CreditedAt,
        };
        var state = catalog.Current;
        if (!CurrentGrant(catalog, request, proof, state) || state?.Groups?.FindPlacement(request.Group) is not { } placement)
            throw ServerOpContract.SlotTransferInProgress();

        string? contacted = null;
        if (_leaders.TryGetLeader(placement.StorageId, out var hint) && placement.EffectiveVoters.AsSpan().Contains(hint.NodeId))
        {
            contacted = hint.NodeId;
            if (await ContactGrantAsync(catalog, request, proof, contacted, token).ConfigureAwait(false) is { } first)
                return first;
        }

        foreach (var voter in placement.EffectiveVoters)
        {
            if (!string.Equals(voter, contacted, StringComparison.Ordinal) && await ContactGrantAsync(catalog, request, proof, voter, token).ConfigureAwait(false) is { } record)
                return record;
        }

        throw ServerOpContract.SlotTransferInProgress();
    }

    private async Task<RangeGrantResult?> ContactGrantAsync(CatalogHostState catalog, RangeGrantFrame request, RangeGrantDecision proof, string node, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (!CurrentGrant(catalog, request, proof, catalog.Current))
            throw ServerOpContract.SlotTransferInProgress();

        var reply = await ContactControlAsync(
            node,
            PeerOperation.RangeGrant,
            request,
            RangeGrantFrame.Parser,
            static (local, target, frame, ct) => local is IRangeGrantHandler handler
                ? handler.ExecuteGrantAsync(target, frame, ct)
                : Task.FromResult<RangeGrantFrame?>(null),
            token).ConfigureAwait(false);
        if (reply == null)
            return null;

        var latest = catalog.Current;
        return !CurrentGrant(catalog, request, proof, latest) || latest?.Groups?.FindPlacement(request.Group) is not { } updated ||
            !updated.EffectiveVoters.AsSpan().Contains(node) || reply.Cluster != request.Cluster || reply.Group != request.Group ||
            reply.Attempt != request.Attempt || reply.Reservation != request.Reservation ||
            reply.Decision != request.Decision || reply.CreditedAt != request.CreditedAt ||
            reply.Record is not { } result || !RangeGrantDriver.Matches(proof, in result) || reply.Term < result.Position.Term
                ? throw ServerOpContract.SlotTransferInProgress()
                : reply.Record;
    }

    private bool CurrentGrant(CatalogHostState catalog, RangeGrantFrame request, RangeGrantDecision proof, CatalogCheckpoint? view) =>
        catalog.IsMetadataVoter(_self) && request.Find(view) == proof;
}
