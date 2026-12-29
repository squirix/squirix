using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Configured admission limits, independent of live resource utilization.</summary>
public sealed partial class PlacementBudget
{
    /// <summary>Gets the maximum number of data groups.</summary>
    [JsonInclude]
    public int MaxDataGroups { get; internal init; }

    /// <summary>Gets the required number of failure domains per group.</summary>
    [JsonInclude]
    public int MinimumFailureDomains { get; internal init; }

    /// <summary>Gets the required surviving replicas after one domain fails.</summary>
    [JsonInclude]
    public int MinimumSurvivingReplicas { get; internal init; }

    /// <summary>Gets the configured budgets matching active volume identities in node ID order.</summary>
    [JsonInclude]
    public ImmutableArray<PlacementHostBudget> Hosts { get; internal init; }
}
