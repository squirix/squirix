using System.Text.Json.Serialization;

namespace Squirix.Tools;

/// <summary>Strict serialization contracts for offline comparison inputs.</summary>
[JsonSourceGenerationOptions(
    AllowDuplicateProperties = false,
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow)]
[JsonSerializable(typeof(OptimizationPlan))]
[JsonSerializable(typeof(OptimizationSample[]))]
internal sealed partial class OptimizationJson : JsonSerializerContext;
