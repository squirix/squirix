using System.Diagnostics.CodeAnalysis;
using System.Threading;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>Outcome of a snapshot read that requires catalog quorum.</summary>
public sealed class ConfirmedSnapshotResult
{
    internal ConfirmedSnapshotResult(ClusterReadView view, CancellationToken token)
    {
        Status = view.Status;
        CatalogRevision = view.Checkpoint?.Revision;
        if (Status != ReadStatus.Success)
            return;

        if (view.Topology is { IsCatalogConfirmed: true, CatalogRevision: { } revision } topology &&
            view.Checkpoint?.Revision == revision && view.EventCursor is { } cursor)
        {
            var snapshot = new Snapshot(topology, view.Checkpoint, cursor, token);
            if (snapshot.Placement is { } placement)
            {
                Snapshot = new ConfirmedSnapshot(snapshot, revision, placement);
                return;
            }
        }

        Status = ReadStatus.CatalogNotReady;
    }

    /// <summary>Gets the outcome of the quorum read.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets the catalog revision when available, including for oversized projections.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the confirmed snapshot is available.</summary>
    [MemberNotNullWhen(true, nameof(Snapshot))]
    public bool IsSuccess => Snapshot != null;

    /// <summary>Gets the confirmed snapshot on success or null on refusal.</summary>
    public ConfirmedSnapshot? Snapshot { get; }
}
