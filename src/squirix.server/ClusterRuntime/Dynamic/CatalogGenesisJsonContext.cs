using System.Text.Json.Serialization;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Source-generated schema for the durable genesis manifest.</summary>
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(CatalogGenesisFile))]
[JsonSerializable(typeof(GenesisManifest))]
[JsonSerializable(typeof(CatalogJoinRequest))]
[JsonSerializable(typeof(CatalogJoinReceipt))]
internal sealed partial class CatalogGenesisJsonContext : JsonSerializerContext;
