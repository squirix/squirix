using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>Evacuation progress for an admitted volume that has not yet been retired.</summary>
public sealed class NodeRemovalProgress
{
    internal NodeRemovalProgress(CatalogRemoval removal, CatalogCheckpoint checkpoint)
    {
        OperationId = removal.Request.OperationId;
        NodeId = removal.Request.NodeId;
        Incarnation = removal.Request.Incarnation;
        AcceptedRevision = removal.Revision;
        Status = removal.Progress(checkpoint);
    }

    /// <summary>Gets the removal request identifier.</summary>
    public Guid OperationId { get; }

    /// <summary>Gets the member being evacuated.</summary>
    public string NodeId { get; }

    /// <summary>Gets the expected volume identity.</summary>
    public Guid Incarnation { get; }

    /// <summary>Gets the revision that accepted the removal.</summary>
    public ulong AcceptedRevision { get; }

    /// <summary>Gets the current stage and outstanding group count, including metadata.</summary>
    public SquirixNodeRemovalStatus Status { get; }
}
