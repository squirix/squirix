using System.Text.Json.Serialization;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.ClusterRuntime.Transport;

/// <summary>Strict schema for the authenticated catalog admission messages.</summary>
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(CatalogJoinRequest), TypeInfoPropertyName = "Request")]
[JsonSerializable(typeof(CatalogJoinReply), TypeInfoPropertyName = "Reply")]
internal sealed partial class CatalogJoinJsonContext : JsonSerializerContext;
