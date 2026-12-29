using System.Text.Json.Serialization;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Source-generated schema for the admitted identities in a catalog checkpoint.</summary>
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(CatalogCheckpointPayload), TypeInfoPropertyName = "Payload")]
[JsonSerializable(typeof(CatalogLogCommand), TypeInfoPropertyName = "Command")]
internal sealed partial class CatalogCheckpointJsonContext : JsonSerializerContext;
