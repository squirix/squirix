using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Source-generated payload metadata for versioned binary administration calls.</summary>
[JsonSourceGenerationOptions(
    GenerationMode = JsonSourceGenerationMode.Metadata,
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    MaxDepth = 32)]
[JsonSerializable(typeof(RemoveNodeRequest))]
[JsonSerializable(typeof(CommandResult))]
[JsonSerializable(typeof(OperationQuery))]
[JsonSerializable(typeof(OperationResult))]
[JsonSerializable(typeof(PageQuery))]
[JsonSerializable(typeof(PageResult<Operation>))]
[JsonSerializable(typeof(PageResult<Member>))]
[JsonSerializable(typeof(PageResult<ReplicaGroup>))]
[JsonSerializable(typeof(RangesResult))]
[JsonSerializable(typeof(Guid?))]
[JsonSerializable(typeof(ConfirmedSnapshotResult))]
[JsonSerializable(typeof(SnapshotResult))]
[JsonSerializable(typeof(ConfirmedTopologyResult))]
[JsonSerializable(typeof(TopologyResult))]
[JsonSerializable(typeof(ApplyPlacementRequest))]
[JsonSerializable(typeof(PlacementRevision))]
[JsonSerializable(typeof(EnrollPlacementHostRequest))]
[JsonSerializable(typeof(RebalanceRequest))]
[JsonSerializable(typeof(DeclareGroupRequest))]
[JsonSerializable(typeof(MoveReplicaRequest))]
[JsonSerializable(typeof(ExpandRequest))]
[JsonSerializable(typeof(TransferLeadershipRequest))]
[JsonSerializable(typeof(ChangeEvent))]
[JsonSerializable(typeof(Capabilities))]
[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(PlacementPolicy))]
[JsonSerializable(typeof(PlacementHost))]
[JsonSerializable(typeof(NodeResult))]
[JsonSerializable(typeof(GroupResult))]
[JsonSerializable(typeof(PlacementResult))]
[JsonSerializable(typeof(PlacementHostResult))]
internal sealed partial class ClusterJson : JsonSerializerContext;
