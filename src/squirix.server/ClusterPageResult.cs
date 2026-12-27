using System;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>Catalog identity, consistency and traversal state for a page read.</summary>
public abstract class ClusterPageResult
{
    private protected ClusterPageResult(ClusterReadView view, bool confirmed)
    {
        Status = view.Status;
        ClusterId = view.Checkpoint?.ClusterId;
        CatalogRevision = view.Checkpoint?.Revision;
        IsCatalogConfirmed = confirmed && Status == ClusterReadStatus.Success;
        Continuation = view.Continuation;
    }

    /// <summary>Gets the outcome of the page read.</summary>
    public ClusterReadStatus Status { get; }

    /// <summary>Gets the persistent cluster identity when a checkpoint was available.</summary>
    public Guid? ClusterId { get; }

    /// <summary>Gets the applied revision, including the current revision on a conflict.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the server confirmed this page's catalog facts through a quorum barrier.</summary>
    public bool IsCatalogConfirmed { get; }

    /// <summary>Gets the next position, or null at the end or on refusal.</summary>
    public ClusterContinuation? Continuation { get; }
}
