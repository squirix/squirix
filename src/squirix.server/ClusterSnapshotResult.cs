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

    /// <summary>Gets the outcome of the snapshot read.</summary>
    public ClusterReadStatus Status { get; }

    /// <summary>Gets the snapshot on success, or null when the read was refused.</summary>
    public ClusterSnapshot? Snapshot { get; }
}
