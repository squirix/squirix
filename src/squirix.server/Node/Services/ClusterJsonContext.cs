using System;
using System.Text.Json.Serialization;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

/// <summary>Embedded management payloads use exact decimal strings for integers wider than 32 bits.</summary>
[JsonSourceGenerationOptions(
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    UseStringEnumConverter = true,
    Converters = [typeof(DecimalStringConverter<ulong>), typeof(DecimalStringConverter<long>), typeof(DecimalStringConverter<UInt128>)])]
[JsonSerializable(typeof(ChangeEvent))]
[JsonSerializable(typeof(Operation))]
[JsonSerializable(typeof(Topology))]
[JsonSerializable(typeof(Snapshot))]
[JsonSerializable(typeof(KeyRange))]
[JsonSerializable(typeof(Member))]
[JsonSerializable(typeof(ReplicaGroup))]
[JsonSerializable(typeof(Capabilities))]
[JsonSerializable(typeof(PlacementSnapshot))]
[JsonSerializable(typeof(PlacementHostBudget))]
internal sealed partial class ClusterJsonContext : JsonSerializerContext;
