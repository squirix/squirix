using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.Adapters.Rest;

[Immutable]
internal sealed class HealthReadyDetailsResponse
{
    internal HealthReadyDetailsResponse(ulong journalBacklogOps, double? snapshotAgeSeconds, bool snapshotInFlight, HealthReadyDetailSections sections)
    {
        JournalBacklogOps = journalBacklogOps;
        SnapshotAgeSeconds = snapshotAgeSeconds;
        SnapshotInFlight = snapshotInFlight;
        ClientPool = sections.ClientPool;
        Coordination = sections.Coordination;
        MemoryPressure = sections.MemoryPressure;
        RetentionCleanup = sections.RetentionCleanup;
        JournalDisk = sections.JournalDisk;
        ReplicaGroups = sections.ReplicaGroups;
    }

    [JsonInclude]
    internal HealthClientPoolDetails ClientPool { get; }

    [JsonInclude]
    internal HealthCoordinationDetails Coordination { get; }

    [JsonInclude]
    [JsonPropertyName("journalBacklogOps")]
    internal ulong JournalBacklogOps { get; }

    [JsonInclude]
    internal HealthJournalDiskDetails JournalDisk { get; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal HealthMemoryPressureDetails? MemoryPressure { get; }

    [JsonInclude]
    internal long? ProcessUptimeSeconds { get; init; }

    [JsonInclude]
    internal string ServerVersion { get; } = BuildMetadata.InformationalVersion;

    [JsonInclude]
    internal HealthReplicaGroupDetails[] ReplicaGroups { get; }

    [JsonInclude]
    internal HealthRetentionCleanupDetails RetentionCleanup { get; }

    [JsonInclude]
    internal double? SnapshotAgeSeconds { get; }

    [JsonInclude]
    internal bool SnapshotInFlight { get; }
}
