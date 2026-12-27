using System;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>Requests a page from a single applied catalog revision.</summary>
public sealed class ClusterPageQuery
{
    /// <summary>Gets the persistent cluster identity to require, if any.</summary>
    public Guid? ExpectedClusterId { get; init; }

    /// <summary>Gets the exact catalog revision to read. A continuation pins this automatically.</summary>
    public ulong? ExpectedCatalogRevision { get; init; }

    /// <summary>Gets a value indicating whether to confirm the catalog through a fresh quorum barrier.</summary>
    public bool RequireCatalogQuorum { get; init; }

    /// <summary>Gets the maximum number of items, from 1 through 500.</summary>
    public int Limit { get; init; } = 100;

    /// <summary>Gets the position returned by the preceding page, or null to start.</summary>
    public ClusterContinuation? Continuation { get; init; }

    /// <summary>Gets the optional owner filter for range pages. Repeat it on every page.</summary>
    public Guid? OwnerGroupId { get; init; }

    /// <summary>Gets the operation domain to include on operation pages.</summary>
    public ClusterOperationKind? OperationKind { get; init; }

    /// <summary>Gets the operation identifier to match within <see cref="OperationKind"/>.</summary>
    public Guid? OperationId { get; init; }

    /// <summary>Gets the optional expansion target filter for operation pages.</summary>
    public Guid? TargetGroupId { get; init; }

    internal OperationKey? OperationKey { get; init; }

    internal Guid? GroupId { get; init; }
}
