using System;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

internal static class ClusterCommandBody
{
    private static readonly ClusterCommandJson Json = ClusterCommandJson.Default;

    internal static (ClusterCommandKind Kind, string Method) Route(string path) => path switch
    {
        "/cluster/v1/groups" => (ClusterCommandKind.DeclareGroup, "POST"),
        "/cluster/v1/placement/host" => (ClusterCommandKind.EnrollPlacementHost, "PUT"),
        "/cluster/v1/placement/evaluations" => (ClusterCommandKind.Rebalance, "POST"),
        "/cluster/v1/placement" => (ClusterCommandKind.ApplyPlacement, "PUT"),
        "/cluster/v1/placement/pause" => (ClusterCommandKind.PauseRebalancing, "POST"),
        "/cluster/v1/placement/resume" => (ClusterCommandKind.ResumeRebalancing, "POST"),
        "/cluster/v1/replica-assignments" => (ClusterCommandKind.MoveReplica, "POST"),
        "/cluster/v1/expansions" => (ClusterCommandKind.Expand, "POST"),
        "/cluster/v1/leadership-transfers" => (ClusterCommandKind.TransferLeadership, "POST"),
        "/cluster/v1/removals" => (ClusterCommandKind.RemoveNode, "POST"),
        _ => (ClusterCommandKind.None, string.Empty),
    };

    internal static ICatalogEdit Parse(ClusterCommandKind kind, ReadOnlySpan<byte> body, GenesisManifest manifest)
    {
        var edit = Decode(kind, body, manifest);
        return edit.ClusterId == Guid.Empty ? throw new JsonException() : edit;
    }

    internal static Guid Target(ICatalogEdit edit) => edit switch
    {
        DeclareGroupCommand declaration => declaration.Request.OperationId,
        MoveReplicaCommand move => move.Request.GroupId,
        ExpandCommand expansion => expansion.Request.TargetGroupId,
        RebalanceCommand evaluation => evaluation.Request.OperationId,
        TransferLeadershipCommand transfer => transfer.Request.GroupId,
        RemoveNodeCommand removal => removal.Request.Incarnation,
        PlacementEdit { Host: { } host } => host.Incarnation,
        _ => edit.ClusterId,
    };

    private static ICatalogEdit Decode(ClusterCommandKind kind, ReadOnlySpan<byte> body, GenesisManifest manifest) => kind switch
    {
        ClusterCommandKind.DeclareGroup => new DeclareGroupCommand(Read(body, Json.DeclareGroupRequest)),
        ClusterCommandKind.MoveReplica => new MoveReplicaCommand(Read(body, Json.MoveReplicaRequest)),
        ClusterCommandKind.Expand => new ExpandCommand(Read(body, Json.ExpandRequest)),
        ClusterCommandKind.ApplyPlacement => PlacementEdit.From(Read(body, Json.ApplyPlacementRequest)),
        ClusterCommandKind.EnrollPlacementHost => PlacementEdit.From(Read(body, Json.EnrollPlacementHostRequest)),
        ClusterCommandKind.PauseRebalancing => Pause(Read(body, Json.PauseRebalancingRequest)),
        ClusterCommandKind.ResumeRebalancing => Resume(Read(body, Json.ResumeRebalancingRequest)),
        ClusterCommandKind.Rebalance => new RebalanceCommand(Read(body, Json.RebalanceRequest)),
        ClusterCommandKind.TransferLeadership => new TransferLeadershipCommand(Read(body, Json.TransferLeadershipRequest)),
        ClusterCommandKind.RemoveNode => Removal(Read(body, Json.RemoveNodeRequest), manifest),
        _ => throw new JsonException(),
    };

    private static PlacementEdit Pause(PauseRebalancingRequest request) =>
        new(request.ClusterId, request.ExpectedCatalogRevision, PolicyRevision: request.ExpectedPolicyRevision, Paused: true);

    private static PlacementEdit Resume(ResumeRebalancingRequest request) =>
        new(request.ClusterId, request.ExpectedCatalogRevision, PolicyRevision: request.ExpectedPolicyRevision, Paused: false);

    private static RemoveNodeCommand Removal(RemoveNodeRequest request, GenesisManifest manifest) =>
        new(new CatalogRemovalRequest(request.ClusterId, request.OperationId, request.NodeId, request.Incarnation), manifest);

    private static T Read<T>(ReadOnlySpan<byte> body, JsonTypeInfo<T> type)
        where T : class => JsonSerializer.Deserialize(body, type) ?? ThrowHelper.Throw<T>(new JsonException());
}
