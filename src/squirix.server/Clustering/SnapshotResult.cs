using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server.Clustering;

/// <summary>Outcome of a snapshot read from a single server.</summary>
public sealed class SnapshotResult
{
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
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the read succeeded and <see cref="Snapshot"/> is available.</summary>
    [MemberNotNullWhen(true, nameof(Snapshot))]
    public bool IsSuccess => Snapshot != null;

    /// <summary>Gets the outcome of the snapshot read.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets the snapshot on success, or null when the read was refused.</summary>
    public Snapshot? Snapshot { get; }
}
