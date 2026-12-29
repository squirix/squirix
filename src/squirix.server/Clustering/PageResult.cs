using System.Collections.Generic;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

#pragma warning disable ZA0901 // RangesResult inherits the closed generic page.
public partial class PageResult<T>
#pragma warning restore ZA0901
{
    internal PageResult(ClusterReadView view, bool confirmed, IReadOnlyList<T>? items)
    {
        Items = items;
        Status = view.Status;
        ClusterId = view.Checkpoint?.ClusterId;
        CatalogRevision = view.Checkpoint?.Revision;
        IsConfirmed = confirmed && Status == ReadStatus.Success;
        Continuation = view.Continuation;
    }
}
