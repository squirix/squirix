using System;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>The result of a single read-only operation lookup.</summary>
public sealed class OperationResult
{
    internal OperationResult(ClusterReadView view, bool confirmed)
    {
        Status = view.Status;
        ClusterId = view.Checkpoint?.ClusterId;
        CatalogRevision = view.Checkpoint?.Revision;
        Operation = view.Operation;
        IsConfirmed = confirmed && Status is ReadStatus.Success or ReadStatus.OperationUnknown;
    }

    /// <summary>Gets the read outcome. Missing evidence does not establish rejection.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the operation was found.</summary>
    [MemberNotNullWhen(true, nameof(Operation))]
    public bool IsSuccess => Operation != null;

    /// <summary>Gets the cluster whose checkpoint was inspected.</summary>
    public Guid? ClusterId { get; }

    /// <summary>Gets the applied revision when available.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the catalog leader confirmed the lookup through a quorum barrier, even if the operation was unknown.</summary>
    public bool IsConfirmed { get; }

    /// <summary>Gets the retained operation, or null if unavailable.</summary>
    public Operation? Operation { get; }
}
