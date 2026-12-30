using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Supported operations and projection limits for the current management surface.</summary>
/// <remarks>Support does not establish caller authorization, leadership, quorum availability or placement eligibility.</remarks>
public sealed class Capabilities
{
    internal const int PageLimit = 500;
    internal const int ProjectionLimit = 4096;

#if !SQUIRIX_SERVER
    [JsonConstructor]
    internal Capabilities()
    {
    }
#endif

    internal Capabilities(bool enabled, bool transfers = false, bool evaluations = false)
    {
        SupportsRebalance = enabled && evaluations;
        SupportsLeadershipTransfer = enabled && transfers;
        SupportsDynamicCluster = enabled;
        SupportsNodeLimits = enabled;
    }

    /// <summary>Gets a value indicating whether the server runs a dynamic cluster.</summary>
    [JsonInclude]
    public bool SupportsDynamicCluster { get; internal init; }

    /// <summary>Gets the maximum number of items in one page.</summary>
    [JsonInclude]
    public int MaxPageSize { get; internal init; } = PageLimit;

    /// <summary>Gets the combined catalog record limit before a full view requires paging.</summary>
    [JsonInclude]
    public int MaxProjectionSize { get; internal init; } = ProjectionLimit;

    /// <summary>Gets a value indicating whether manual data group elections can be requested.</summary>
    [JsonInclude]
    public bool SupportsLeadershipTransfer { get; internal init; }

    /// <summary>Gets a value indicating whether the server supports edits to enrolled host budgets.</summary>
    [JsonInclude]
    [JsonPropertyName("SupportsBudgetUpdates")]
    public bool SupportsNodeLimits { get; internal init; }

    /// <summary>Gets a value indicating whether callers can request a single placement evaluation.</summary>
    [JsonInclude]
    public bool SupportsRebalance { get; internal init; }
}
