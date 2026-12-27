using System;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>The result of a single read-only operation lookup.</summary>
public sealed class ClusterOperationResult
{
    internal ClusterOperationResult(ClusterReadView view, bool confirmed)
    {
        Status = view.Status;
        ClusterId = view.Checkpoint?.ClusterId;
        CatalogRevision = view.Checkpoint?.Revision;
        Operation = view.Operation;
        IsCatalogConfirmed = confirmed && Status is ClusterReadStatus.Success or ClusterReadStatus.OperationUnknown;
    }

    /// <summary>Gets the read outcome. Missing evidence does not establish rejection.</summary>
    public ClusterReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the operation was found.</summary>
    [MemberNotNullWhen(true, nameof(Operation))]
    public bool IsSuccess => Operation != null;

    /// <summary>Gets the cluster whose checkpoint was inspected.</summary>
    public Guid? ClusterId { get; }

    /// <summary>Gets the applied revision when available.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the reporting leader confirmed the lookup.</summary>
    public bool IsCatalogConfirmed { get; }

    /// <summary>Gets the retained operation, or null if unavailable.</summary>
    public ClusterOperation? Operation { get; }
}
