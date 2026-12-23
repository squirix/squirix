using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffParticipant : IRangeRetirementHandler
{
    public async Task<RangeRetirementFrame?> ExecuteRetirementAsync(string peer, RangeRetirementFrame request, CancellationToken token)
    {
        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Retirement requires a current metadata voter.");

        var id = request.Value;
        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || request.Find(_catalog.Current) == null ||
            _committers.FindAuthorized(id.Group.ToString("N")) is not { } leader ||
            leader.RunningPipeline is not { } pipeline || !Current())
            return null;

        var proof = await RangeRetirementDriver.ProveAsync(leader, id.Cluster, id.Group, id.Revision, token).ConfigureAwait(false);
        var reply = new RangeRetirementFrame { Value = proof };
        return Current() && proof.BarrierTerm == pipeline.Term && request.Matches(reply) ? reply : null;

        bool Current()
        {
            return ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
            _catalog.IsMetadataVoter(peer) && request.Find(_catalog.Current) != null;
        }
    }
}
