using System;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Expands the initial range map onto one ready, empty group. Retry with the original target.</summary>
public sealed class ExpandRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the catalog revision required for new work.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the policy revision required for new work.</summary>
    public required ulong ExpectedPolicyRevision { get; init; }

    /// <summary>Gets the destination data group identifier.</summary>
    public required Guid TargetGroupId { get; init; }
}
