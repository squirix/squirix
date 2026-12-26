using System.Text.Json.Serialization;

namespace Squirix.Server.Host;

/// <summary>Strict JSON metadata for local expansion requests.</summary>
[JsonSerializable(typeof(ExpansionRequest))]
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    RespectRequiredConstructorParameters = true,
    RespectNullableAnnotations = true)]
internal sealed partial class ExpansionJsonContext : JsonSerializerContext;
