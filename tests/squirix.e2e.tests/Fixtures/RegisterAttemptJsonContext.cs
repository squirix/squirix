using System.Text.Json.Serialization;

namespace Squirix.E2ETests.Fixtures;

/// <summary>Serializes the transport evidence without reflection.</summary>
[JsonSourceGenerationOptions(RespectNullableAnnotations = true, RespectRequiredConstructorParameters = true)]
[JsonSerializable(typeof(RegisterAttempt))]
internal sealed partial class RegisterAttemptJsonContext : JsonSerializerContext;
