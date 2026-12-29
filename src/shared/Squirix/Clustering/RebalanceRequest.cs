using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Requests a single placement evaluation at the specified catalog and policy revisions.</summary>
public sealed class RebalanceRequest
{
    /// <summary>Gets the persistent cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the unique operation identifier to reuse on retries.</summary>
    [JsonRequired]
    public Guid OperationId { get; init; } = Guid.NewGuid();

    /// <summary>Gets the expected catalog revision before acceptance.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the expected placement policy revision.</summary>
    public required ulong ExpectedPolicyRevision { get; init; }
}
