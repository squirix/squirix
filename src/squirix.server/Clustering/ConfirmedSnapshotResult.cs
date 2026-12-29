using System.Threading;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class ConfirmedSnapshotResult
{
    internal ConfirmedSnapshotResult(ClusterReadView view, CancellationToken token)
    {
        Status = view.Status;
        CatalogRevision = view.Checkpoint?.Revision;
        if (Status == ReadStatus.ProjectionTooLarge)
            PageCursor = view.EventCursor;
        if (Status != ReadStatus.Success)
            return;

        if (ConfirmedTopology.Create(view) is { } topology && view.EventCursor is { } cursor)
        {
            var snapshot = new Snapshot(topology.Source, view.Checkpoint, cursor, token);
            if (snapshot.Placement is { } placement)
            {
                Snapshot = new ConfirmedSnapshot(snapshot, topology, placement);
                return;
            }
        }

        Status = ReadStatus.CatalogNotReady;
    }
}
