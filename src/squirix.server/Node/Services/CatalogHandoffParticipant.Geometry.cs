using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffParticipant : IRangeGeometryHandler
{
    public async Task<RangeGeometryFrame?> ExecuteGeometryAsync(string peer, RangeGeometryFrame request, CancellationToken token)
    {
        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Geometry changes require a current metadata voter.");

        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || request.Find(_catalog.Current) is not { } proof ||
            _committers.FindAuthorized(request.Group.ToString("N")) is not { } leader ||
            leader.RunningPipeline is not { } pipeline || !Current())
            return null;

        var record = await RangeGeometryDriver.AdvanceOwnerAsync(leader, request.Cluster, proof, token).ConfigureAwait(false);
        bool? separable = null;
        if (RangeGeometryDriver.NeedsSplitCheck(_catalog.Current, proof))
        {
            if (leader.Applier.RangeParticipant is not RangeParticipant participant)
                return null;
            separable = await participant.CheckSplitAsync(record, token).ConfigureAwait(false);
        }

        return !Current() || record.Cluster != request.Cluster || record.Position.Term > pipeline.Term ||
            record.Step != RangeGeometryDriver.Expected(proof) || !RangeParticipant.Geometry.MatchesGeometry(proof, record)
                ? null
                : new RangeGeometryFrame
                {
                    Cluster = request.Cluster,
                    Group = request.Group,
                    Attempt = request.Attempt,
                    Reservation = request.Reservation,
                    Decision = request.Decision,
                    Published = request.Published,
                    Term = pipeline.Term,
                    Record = record,
                    Separable = separable,
                };

        bool Current()
        {
            return ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
            _catalog.IsMetadataVoter(peer) && request.Find(_catalog.Current) is { } current &&
            current.Change.SameAs(proof.Change) && current with { Change = proof.Change } == proof;
        }
    }
}
