using System;
#if SQUIRIX_SERVER
using Squirix.Server.Node.Services;
#endif

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Requests a page from a single applied catalog revision.</summary>
public sealed class PageQuery
{
    /// <summary>Gets the persistent cluster identity to require, if any.</summary>
    public Guid? ExpectedClusterId { get; init; }

    /// <summary>Gets the exact catalog revision to read. A continuation pins this automatically.</summary>
    public ulong? ExpectedCatalogRevision { get; init; }

    /// <summary>Gets a value indicating whether to confirm the catalog through a fresh quorum barrier.</summary>
    public bool Confirmed { get; init; }

    /// <summary>Gets the maximum number of items, from 1 through 500.</summary>
    public int Limit { get; init; } = 100;

    /// <summary>Gets the position returned by the preceding page, or null to start.</summary>
    public ContinuationToken? Continuation { get; init; }

    /// <summary>Gets the optional owner filter for range pages. Repeat it on every page.</summary>
    public Guid? OwnerGroupId { get; init; }

    /// <summary>Gets the operation domain to include on operation pages.</summary>
    public OperationKind? OperationKind { get; init; }

    /// <summary>Gets the operation identifier to match within <see cref="OperationKind"/>.</summary>
    public Guid? OperationId { get; init; }

    /// <summary>Gets the optional expansion target filter for operation pages.</summary>
    public Guid? TargetGroupId { get; init; }

#if SQUIRIX_SERVER
    internal OperationKey? OperationKey { get; init; }
#endif

    internal Guid? GroupId { get; init; }
}
