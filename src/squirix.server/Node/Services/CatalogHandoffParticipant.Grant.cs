using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffParticipant : IRangeGrantHandler
{
    public async Task<RangeGrantFrame?> ExecuteGrantAsync(string peer, RangeGrantFrame request, CancellationToken token)
    {
        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Grant changes require a current metadata voter.");

        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || request.Find(_catalog.Current) is not { } proof ||
            _committers.FindAuthorized(request.Group.ToString("N")) is not { } leader ||
            leader.RunningPipeline is not { } pipeline || !Current())
            return null;

        var record = await RangeGrantParticipantDriver.AdvanceAsync(leader, request.Cluster, proof, token).ConfigureAwait(false);
        return !Current() || record.Position.Term > pipeline.Term || !RangeGrantDriver.Matches(proof, in record)
            ? null
            : new RangeGrantFrame
            {
                Cluster = request.Cluster,
                Group = request.Group,
                Attempt = request.Attempt,
                Reservation = request.Reservation,
                Decision = request.Decision,
                CreditedAt = request.CreditedAt,
                Term = pipeline.Term,
                Record = record,
            };

        bool Current()
        {
            return ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
            _catalog.IsMetadataVoter(peer) && request.Find(_catalog.Current) == proof;
        }
    }
}
