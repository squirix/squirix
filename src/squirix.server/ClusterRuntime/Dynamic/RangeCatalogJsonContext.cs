using System.Collections.Immutable;
using System.Text.Json.Serialization;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Defines the strict JSON format for range checkpoint metadata.</summary>
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(ImmutableArray<LeadershipReceipt>), TypeInfoPropertyName = "Transfers")]
[JsonSerializable(typeof(ImmutableArray<PlacementEvaluation>), TypeInfoPropertyName = "Evaluations")]
[JsonSerializable(typeof(RangeCatalogMetadata), TypeInfoPropertyName = "Metadata")]
internal sealed partial class RangeCatalogJsonContext : JsonSerializerContext;
