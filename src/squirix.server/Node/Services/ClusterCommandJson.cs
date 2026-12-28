using System.Text.Json.Serialization;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

/// <summary>Strict request schema for bounded HTTPS cluster commands.</summary>
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    MaxDepth = 4,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    Converters = [typeof(DecimalStringConverter<ulong>), typeof(DecimalStringConverter<long>)])]
[JsonSerializable(typeof(DeclareGroupRequest))]
[JsonSerializable(typeof(EnrollPlacementHostRequest))]
[JsonSerializable(typeof(ApplyPlacementRequest))]
[JsonSerializable(typeof(PauseRebalancingRequest))]
[JsonSerializable(typeof(ResumeRebalancingRequest))]
[JsonSerializable(typeof(MoveReplicaRequest))]
[JsonSerializable(typeof(ExpandRequest))]
[JsonSerializable(typeof(RemoveNodeRequest))]
[JsonSerializable(typeof(TransferLeadershipRequest))]
[JsonSerializable(typeof(RebalanceRequest))]
internal sealed partial class ClusterCommandJson : JsonSerializerContext;
