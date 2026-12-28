using System;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

internal static class ClusterCommandBody
{
    private static readonly ClusterCommandJson Json = ClusterCommandJson.Default;

    internal static (CommandKind Kind, string Method) Route(string path) => path switch
    {
        "/cluster/v1/groups" => (CommandKind.DeclareGroup, "POST"),
        "/cluster/v1/placement/host" => (CommandKind.EnrollPlacementHost, "PUT"),
        "/cluster/v1/placement/evaluations" => (CommandKind.Rebalance, "POST"),
        "/cluster/v1/placement" => (CommandKind.ApplyPlacement, "PUT"),
        "/cluster/v1/placement/pause" => (CommandKind.PauseRebalancing, "POST"),
        "/cluster/v1/placement/resume" => (CommandKind.ResumeRebalancing, "POST"),
        "/cluster/v1/replica-assignments" => (CommandKind.MoveReplica, "POST"),
        "/cluster/v1/expansions" => (CommandKind.Expand, "POST"),
        "/cluster/v1/leadership-transfers" => (CommandKind.TransferLeadership, "POST"),
        "/cluster/v1/removals" => (CommandKind.RemoveNode, "POST"),
        _ => (CommandKind.None, string.Empty),
    };

    internal static ICatalogEdit Parse(CommandKind kind, ReadOnlySpan<byte> body, GenesisManifest manifest)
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

    private static ICatalogEdit Decode(CommandKind kind, ReadOnlySpan<byte> body, GenesisManifest manifest) => kind switch
    {
        CommandKind.DeclareGroup => new DeclareGroupCommand(Read(body, Json.DeclareGroupRequest)),
        CommandKind.MoveReplica => new MoveReplicaCommand(Read(body, Json.MoveReplicaRequest)),
        CommandKind.Expand => new ExpandCommand(Read(body, Json.ExpandRequest)),
        CommandKind.ApplyPlacement => PlacementEdit.From(Read(body, Json.ApplyPlacementRequest)),
        CommandKind.EnrollPlacementHost => PlacementEdit.From(Read(body, Json.EnrollPlacementHostRequest)),
        CommandKind.PauseRebalancing => Pause(Read(body, Json.PauseRebalancingRequest)),
        CommandKind.ResumeRebalancing => Resume(Read(body, Json.ResumeRebalancingRequest)),
        CommandKind.Rebalance => new RebalanceCommand(Read(body, Json.RebalanceRequest)),
        CommandKind.TransferLeadership => new TransferLeadershipCommand(Read(body, Json.TransferLeadershipRequest)),
        CommandKind.RemoveNode => Removal(Read(body, Json.RemoveNodeRequest), manifest),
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
