using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class NodeRemovalProgress
{
    internal NodeRemovalProgress(CatalogRemoval removal, CatalogCheckpoint checkpoint)
    {
        OperationId = removal.Request.OperationId;
        NodeId = removal.Request.NodeId;
        Incarnation = removal.Request.Incarnation;
        AcceptedRevision = removal.Revision;
        Status = removal.Progress(checkpoint);
    }
}
