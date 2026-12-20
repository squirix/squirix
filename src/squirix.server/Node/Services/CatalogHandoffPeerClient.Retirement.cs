using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    private async Task<RangeGroupLifecycleProof> ProveRetirementAsync(
        CatalogHostState catalog, Guid group, ulong revision, CancellationToken token)
    {
        var state = catalog.Current;
        if (catalog.Manifest.Version != GenesisManifest.RangeVersion || !catalog.IsMetadataVoter(_self) ||
            state?.Groups?.FindPlacement(group) is not { Proof: { } proof } placement)
            throw ServerOpContract.SlotTransferInProgress();

        var configuration = placement.EffectivePromotion?.ConfigurationIndex ?? proof.ConfigurationIndex;
        var request = new RangeRetirementFrame { Value = new(catalog.Manifest.ClusterId, group, revision, configuration, 0, 0, 0, 0) };
        if (request.Find(state) == null)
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
            if (voter != contacted && await TryOwnerAsync(voter).ConfigureAwait(false) is { } result)
                return result;
        }

        throw ServerOpContract.SlotTransferInProgress();

        async Task<RangeGroupLifecycleProof?> TryOwnerAsync(string node)
        {
            token.ThrowIfCancellationRequested();
            if (!Current())
                throw ServerOpContract.SlotTransferInProgress();

            var reply = await ContactControlAsync(node, PeerOperation.RangeRetirement, request, RangeRetirementFrame.Parser,
                ct => _local is IRangeRetirementHandler handler ? handler.ExecuteRetirementAsync(node, request, ct) :
                    Task.FromResult<RangeRetirementFrame?>(null), token).ConfigureAwait(false);
            if (reply == null)
                return null;
            if (!Current() || !request.Matches(reply) || reply.Value.BarrierIndex <= proof.CommitIndex ||
                reply.Value.BarrierTerm < (placement.EffectivePromotion?.ConfigurationTerm ?? proof.Term))
                throw ServerOpContract.SlotTransferInProgress();

            return reply.Value;

            bool Current() => catalog.IsMetadataVoter(_self) && request.Find(catalog.Current) is { } current &&
                current.EffectiveVoters.AsSpan().Contains(node);
        }
    }
}
