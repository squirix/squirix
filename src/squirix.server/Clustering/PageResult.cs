using System;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>Catalog identity, consistency and traversal state for a page read.</summary>
public abstract class PageResult
{
    private protected PageResult(ClusterReadView view, bool confirmed)
    {
        Status = view.Status;
        ClusterId = view.Checkpoint?.ClusterId;
        CatalogRevision = view.Checkpoint?.Revision;
        IsCatalogConfirmed = confirmed && Status == ReadStatus.Success;
        Continuation = view.Continuation;
    }

    /// <summary>Gets the outcome of the page read.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets the persistent cluster identity when a checkpoint was available.</summary>
    public Guid? ClusterId { get; }

    /// <summary>Gets the applied revision, including the current revision on a conflict.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the server confirmed this page's catalog facts through a quorum barrier.</summary>
    public bool IsCatalogConfirmed { get; }

    /// <summary>Gets the next position, or null at the end or on refusal.</summary>
    public ContinuationToken? Continuation { get; }
}
