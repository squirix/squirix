using System.Text.Json.Serialization;

namespace Squirix.Server.Host;

/// <summary>Strict JSON metadata for local placement requests.</summary>
[JsonSerializable(typeof(ExpansionRequest))]
[JsonSerializable(typeof(RemovalRequest))]
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    RespectRequiredConstructorParameters = true,
    RespectNullableAnnotations = true)]
internal sealed partial class ExpansionJsonContext : JsonSerializerContext;
