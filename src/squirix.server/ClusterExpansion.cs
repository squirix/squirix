using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>The accepted expansion and any terminal evidence retained by the catalog.</summary>
public sealed class ClusterExpansion
{
    internal ClusterExpansion(RangeExpansion expansion, RangeCatalogMetadata metadata)
    {
        OperationId = expansion.Plan;
        TargetGroupId = expansion.Target;
        AcceptedRevision = expansion.Accepted;
        CompletedRevision = expansion.Completed == 0 ? null : expansion.Completed;
        IsBlocked = expansion.ExportFailures(metadata) >= 2;
    }

    /// <summary>Gets the accepted plan identifier.</summary>
    public Guid OperationId { get; }

    /// <summary>Gets the destination group.</summary>
    public Guid TargetGroupId { get; }

    /// <summary>Gets the revision that accepted the plan.</summary>
    public ulong AcceptedRevision { get; }

    /// <summary>Gets the completion revision after final cleanup, or null while active.</summary>
    public ulong? CompletedRevision { get; }

    /// <summary>Gets a value indicating whether repeated export failures prevent new batches.</summary>
    public bool IsBlocked { get; }
}
