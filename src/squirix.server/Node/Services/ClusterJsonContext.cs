using System;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

namespace Squirix.Server.Node.Services;

/// <summary>Embedded management payloads use exact decimal strings for integers wider than 32 bits.</summary>
[JsonSourceGenerationOptions(
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UseStringEnumConverter = true,
    Converters = new[] { typeof(DecimalStringConverter<ulong>), typeof(DecimalStringConverter<long>), typeof(DecimalStringConverter<UInt128>) })]
[JsonSerializable(typeof(ClusterTopology))]
[JsonSerializable(typeof(ClusterSnapshot))]
[JsonSerializable(typeof(ClusterRange))]
[JsonSerializable(typeof(ClusterMember))]
[JsonSerializable(typeof(ReplicaGroup))]
[SuppressMessage("Design", "MA0182", Justification = "ClusterJsonTests exercises this contract before HTTP reads are enabled.")]
internal sealed partial class ClusterJsonContext : JsonSerializerContext;
