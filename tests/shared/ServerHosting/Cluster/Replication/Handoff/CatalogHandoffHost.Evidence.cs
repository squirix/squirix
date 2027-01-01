using System;
using System.Text.Json.Serialization;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private sealed record AtomicEvidence(
        [property: JsonPropertyName("first")]
        string First,
        [property: JsonPropertyName("second")]
        string Second,
        string OperationId,
        [property: JsonPropertyName("invoked")]
        int Invoked,
        [property: JsonPropertyName("lostAt")]
        int LostAt,
        [property: JsonPropertyName("retryAt")]
        int RetryAt,
        [property: JsonPropertyName("previous")]
        ulong Previous,
        [property: JsonPropertyName("elected")]
        ulong Elected,
        [property: JsonPropertyName("restart")]
        int Restart,
        [property: JsonPropertyName("events")]
        AtomicRemoveHistory.Observation[] Events,
        [property: JsonPropertyName("order")]
        int[]? Order);

    private sealed record GeometryEvidence(
        [property: JsonPropertyName("active")]
        long Active,
        [property: JsonPropertyName("releasing")]
        long Releasing,
        [property: JsonPropertyName("completed")]
        long Completed,
        [property: JsonPropertyName("verified")]
        long Verified,
        [property: JsonPropertyName("operation")]
        string Operation,
        [property: JsonPropertyName("replicas")]
        int Replicas,
        Guid Attempt,
        Guid Owner,
        [property: JsonPropertyName("boundary")]
        ulong Boundary,
        [property: JsonPropertyName("parents")]
        Guid[] Parents,
        [property: JsonPropertyName("successors")]
        Guid[] Successors,
        ulong Reservation,
        ulong Decision,
        ulong Published,
        ulong Released,
        [property: JsonPropertyName("fence")]
        HandoffLogPosition Fence,
        [property: JsonPropertyName("applied")]
        HandoffLogPosition Applied,
        [property: JsonPropertyName("cleanup")]
        HandoffLogPosition Cleanup,
        [property: JsonPropertyName("keys")]
        string[] Keys,
        [property: JsonPropertyName("values")]
        string[] Values);

    [JsonSourceGenerationOptions(RespectNullableAnnotations = true, RespectRequiredConstructorParameters = true)]
    [JsonSerializable(typeof(AtomicEvidence))]
    [JsonSerializable(typeof(GeometryEvidence))]
    private sealed partial class EvidenceJsonContext : JsonSerializerContext;
}
