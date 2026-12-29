using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class ConfirmedTopology
{
    internal static ConfirmedTopology? Create(ClusterReadView view)
    {
        if (!view.IsTopologyConfirmed || view.Topology is not { MetadataGroup: { } metadata } topology ||
            topology.CatalogRevision is not { } revision || topology.RangeMapRevision is not { } map)
            return null;

        var checkpoint = view.Checkpoint;
        return checkpoint?.Revision == revision && checkpoint.Ranges?.Revision == map
            ? new ConfirmedTopology(topology, revision, map, metadata)
            : null;
    }
}
