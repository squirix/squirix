using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class OperationResult
{
    internal OperationResult(ClusterReadView view, bool confirmed)
    {
        Status = view.Status;
        ClusterId = view.Checkpoint?.ClusterId;
        CatalogRevision = view.Checkpoint?.Revision;
        Operation = view.Operation;
        IsConfirmed = confirmed && Status is ReadStatus.Success or ReadStatus.OperationUnknown;
    }
}
