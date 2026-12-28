using System;

namespace Squirix.Server.Clustering;

/// <summary>Requests a single placement evaluation at the specified catalog and policy revisions.</summary>
public sealed class RebalanceRequest
{
    /// <summary>Gets the persistent cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the unique operation identifier to reuse on retries.</summary>
    public required Guid OperationId { get; init; }

    /// <summary>Gets the expected catalog revision before acceptance.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the expected placement policy revision.</summary>
    public required ulong ExpectedPolicyRevision { get; init; }
}
