using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a snapshot read from a single server.</summary>
public sealed class SnapshotResult
{
#if !SQUIRIX_SERVER
    [JsonConstructor]
    internal SnapshotResult()
    {
    }
#endif

    internal SnapshotResult(ReadStatus status, ulong? revision)
    {
        Status = status;
        CatalogRevision = revision;
    }

    internal SnapshotResult(Snapshot snapshot)
    {
        Status = ReadStatus.Success;
        CatalogRevision = snapshot.Topology.CatalogRevision;
        Snapshot = snapshot;
    }

    /// <summary>Gets the applied catalog revision on success or when paging is required.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the read succeeded and <see cref="Snapshot"/> is available.</summary>
    [MemberNotNullWhen(true, nameof(Snapshot))]
    public bool IsSuccess => Snapshot != null;

    /// <summary>Gets the outcome of the snapshot read.</summary>
    [JsonInclude]
    public ReadStatus Status { get; internal init; }

    /// <summary>Gets the snapshot on success, or null when the read was refused.</summary>
    [JsonInclude]
    public Snapshot? Snapshot { get; internal init; }

    /// <summary>Gets the watch position captured before the read, including when the snapshot requires paging.</summary>
    [JsonIgnore]
    public string? EventCursor => Snapshot?.EventCursor ?? PageCursor;

    [JsonInclude]
    internal string? PageCursor { get; set; }
}
