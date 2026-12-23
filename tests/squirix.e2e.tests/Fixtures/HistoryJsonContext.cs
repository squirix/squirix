using System.Collections.Generic;
using System.Text.Json.Serialization;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;

namespace Squirix.E2ETests.Fixtures;

/// <summary>Provides metadata for portable process-history artifacts.</summary>
[JsonSourceGenerationOptions(RespectNullableAnnotations = true, RespectRequiredConstructorParameters = true)]
[JsonSerializable(typeof(List<RegisterEffectAudit.Effect>), TypeInfoPropertyName = "Effects")]
[JsonSerializable(typeof(List<HistoryJsonContext.Verdict>), TypeInfoPropertyName = "Verdicts")]
[JsonSerializable(typeof(int[]))]
[JsonSerializable(typeof(HistoryJsonContext.PartitionEvidence), TypeInfoPropertyName = "PartitionEvidenceInfo")]
[JsonSerializable(typeof(HistoryJsonContext.Verdict), TypeInfoPropertyName = "VerdictInfo")]
[JsonSerializable(typeof(HistoryJsonContext.Manifest), TypeInfoPropertyName = "ManifestInfo")]
[JsonSerializable(typeof(HistoryJsonContext.Recovery), TypeInfoPropertyName = "RecoveryInfo")]
[JsonSerializable(typeof(HistoryJsonContext.Overlap), TypeInfoPropertyName = "OverlapInfo")]
[JsonSerializable(typeof(HistoryJsonContext.AtomicWitness), TypeInfoPropertyName = "AtomicWitnessInfo")]
internal sealed partial class HistoryJsonContext : JsonSerializerContext
{
    internal sealed record Verdict(string Path, string Sha256, bool Expected, bool Accepted, List<string> Violations);

    internal sealed record PartitionEvidence(string Key, int Majority, int[] Minority, string[][] Refusals, long Written, long Retained);

    internal sealed record Manifest(
        [property: JsonPropertyName("groups")] Dictionary<string, string> Groups,
        [property: JsonPropertyName("probe")] string Probe);

    internal sealed record Recovery(
        [property: JsonPropertyName("partitionKey")] string PartitionKey,
        [property: JsonPropertyName("readback")] long[] Readback);

    internal sealed record Overlap(
        [property: JsonPropertyName("active")] long Active,
        [property: JsonPropertyName("closing")] long Closing,
        [property: JsonPropertyName("partition")] PartitionEvidence? Partition);

    internal sealed record AtomicWitness(
        [property: JsonPropertyName("keys")] string[] Keys,
        [property: JsonPropertyName("rejectedKeys")] string[] RejectedKeys,
        [property: JsonPropertyName("recovery")] int Recovery,
        [property: JsonPropertyName("events")] AtomicRemoveHistory.Observation[] Events,
        [property: JsonPropertyName("order")] int[]? Order,
        [property: JsonPropertyName("accepted")] bool Accepted);
}
