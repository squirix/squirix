using System;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Preconditions for pausing or resuming placement without changing other settings.</summary>
public sealed class PlacementRevision
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the catalog revision on which the edit is based.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the policy revision on which the edit is based.</summary>
    public required ulong ExpectedPolicyRevision { get; init; }
}
