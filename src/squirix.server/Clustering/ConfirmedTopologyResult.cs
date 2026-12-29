using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class ConfirmedTopologyResult
{
    internal ConfirmedTopologyResult(ClusterReadView view)
    {
        Status = view.Status;
        CatalogRevision = view.Checkpoint?.Revision;
        if (Status != ReadStatus.Success)
            return;

        Topology = ConfirmedTopology.Create(view);
        if (Topology == null)
            Status = ReadStatus.CatalogNotReady;
    }
}
