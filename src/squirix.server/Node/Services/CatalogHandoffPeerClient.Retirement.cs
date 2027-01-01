using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    private async Task<RangeGroupLifecycleProof?> ContactRetirementAsync(
        CatalogHostState catalog,
        RangeRetirementFrame request,
        ulong commitIndex,
        ulong configurationTerm,
        string node,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (!Current())
            throw ServerOpContract.SlotTransferInProgress();

        var reply = await ContactControlAsync(
            node,
            PeerOperation.RangeRetirement,
            request,
            RangeRetirementFrame.Parser,
            static (local, target, frame, ct) => local is IRangeRetirementHandler handler
                ? handler.ExecuteRetirementAsync(target, frame, ct)
                : Task.FromResult<RangeRetirementFrame?>(null),
            token).ConfigureAwait(false);
        if (reply == null)
            return null;
        return !Current() || !request.Matches(reply) || reply.Value.BarrierIndex <= commitIndex || reply.Value.BarrierTerm < configurationTerm
            ? throw ServerOpContract.SlotTransferInProgress()
            : reply.Value;

        bool Current()
        {
            return catalog.IsMetadataVoter(_self) && request.Find(catalog.Current) is { } current && current.EffectiveVoters.AsSpan().Contains(node);
        }
    }

    private async Task<RangeGroupLifecycleProof> ProveRetirementAsync(CatalogHostState catalog, Guid group, ulong revision, CancellationToken token)
    {
        var state = catalog.Current;
        if (catalog.Manifest.Version != GenesisManifest.RangeVersion || !catalog.IsMetadataVoter(_self) ||
            state?.Groups?.FindPlacement(group) is not { Proof: { } proof } placement)
            throw ServerOpContract.SlotTransferInProgress();

        var configuration = placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex;
        var request = new RangeRetirementFrame { Value = new RangeGroupLifecycleProof(catalog.Manifest.ClusterId, group, revision, configuration, 0, 0, 0, 0) };
        if (request.Find(state) == null)
            throw ServerOpContract.SlotTransferInProgress();

        string? contacted = null;
        if (_leaders.TryGetLeader(placement.StorageId, out var hint) && placement.EffectiveVoters.AsSpan().Contains(hint.NodeId))
        {
            contacted = hint.NodeId;
            if (await ContactRetirementAsync(catalog, request, proof.CommitIndex, placement.EffectivePromotion?.ConfigurationTerm ?? proof.Term, contacted, token)
                   .ConfigureAwait(false) is { } first)
                return first;
        }

        foreach (var voter in placement.EffectiveVoters)
        {
            if (!string.Equals(voter, contacted, StringComparison.Ordinal) && await ContactRetirementAsync(
                    catalog,
                    request,
                    proof.CommitIndex,
                    placement.EffectivePromotion?.ConfigurationTerm ?? proof.Term,
                    voter,
                    token).ConfigureAwait(false) is { } result)
                return result;
        }

        throw ServerOpContract.SlotTransferInProgress();
    }
}
