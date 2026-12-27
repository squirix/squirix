using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server;

/// <summary>Outcome of a snapshot read from a single server.</summary>
public sealed class ClusterSnapshotResult
{
    internal ClusterSnapshotResult(ClusterReadStatus status)
    {
        Status = status;
    }

    internal ClusterSnapshotResult(ClusterSnapshot snapshot)
    {
        Status = ClusterReadStatus.Success;
        Snapshot = snapshot;
    }

    /// <summary>Gets a value indicating whether the read succeeded and <see cref="Snapshot"/> is available.</summary>
    [MemberNotNullWhen(true, nameof(Snapshot))]
    public bool IsSuccess => Snapshot != null;

    /// <summary>Gets the outcome of the snapshot read.</summary>
    public ClusterReadStatus Status { get; }

    /// <summary>Gets the snapshot on success, or null when the read was refused.</summary>
    public ClusterSnapshot? Snapshot { get; }
}
