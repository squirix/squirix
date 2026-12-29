using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class RangesResult
{
    internal RangesResult(ClusterReadView view, bool confirmed)
        : base(view, confirmed, view.Ranges)
    {
        if (Items != null && view.Checkpoint?.Ranges is { } map)
        {
            RangeMapRevision = map.Revision;
            HasRangeOverlays = !map.Metadata.Overlays.IsEmpty;
        }
    }
}
