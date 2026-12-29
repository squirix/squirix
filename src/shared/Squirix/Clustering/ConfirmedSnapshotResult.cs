using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a snapshot read that requires catalog quorum.</summary>
public sealed partial class ConfirmedSnapshotResult
{
    /// <summary>Gets the outcome of the quorum read.</summary>
    [JsonInclude]
    public ReadStatus Status { get; internal init; }

    /// <summary>Gets the catalog revision when available, including for oversized projections.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the confirmed snapshot is available.</summary>
    [MemberNotNullWhen(true, nameof(Snapshot))]
    public bool IsSuccess => Snapshot != null;

    /// <summary>Gets the confirmed snapshot on success or null on refusal.</summary>
    [JsonInclude]
    public ConfirmedSnapshot? Snapshot { get; internal init; }

    /// <summary>Gets the watch position captured before the read, including when the snapshot requires paging.</summary>
    [JsonIgnore]
    public string? EventCursor => Snapshot?.EventCursor ?? PageCursor;

    [JsonInclude]
    internal string? PageCursor { get; set; }
}
