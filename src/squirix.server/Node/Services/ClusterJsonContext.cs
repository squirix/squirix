using System;
using System.Text.Json.Serialization;

namespace Squirix.Server.Node.Services;

/// <summary>Embedded management payloads use exact decimal strings for integers wider than 32 bits.</summary>
[JsonSourceGenerationOptions(
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UseStringEnumConverter = true,
    Converters = [typeof(DecimalStringConverter<ulong>), typeof(DecimalStringConverter<long>), typeof(DecimalStringConverter<UInt128>)])]
[JsonSerializable(typeof(ClusterEvent))]
[JsonSerializable(typeof(ClusterOperation))]
[JsonSerializable(typeof(ClusterTopology))]
[JsonSerializable(typeof(ClusterSnapshot))]
[JsonSerializable(typeof(ClusterRange))]
[JsonSerializable(typeof(ClusterMember))]
[JsonSerializable(typeof(ReplicaGroup))]
[JsonSerializable(typeof(ClusterCapabilities))]
[JsonSerializable(typeof(PlacementSnapshot))]
[JsonSerializable(typeof(PlacementHostBudget))]
internal sealed partial class ClusterJsonContext : JsonSerializerContext;
