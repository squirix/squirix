using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>The detached placement policy and admission limits at the snapshot revision.</summary>
public sealed partial class PlacementSnapshot
{
    /// <summary>Gets the detached policy at this snapshot revision.</summary>
    [JsonInclude]
    public PlacementPolicy Policy { get; internal init; }

    /// <summary>Gets the admission limits, or null when no budget is configured.</summary>
    [JsonInclude]
    public PlacementBudget? Budget { get; internal init; }

    /// <summary>Gets the accepted planner intent, if any.</summary>
    [JsonInclude]
    public PlacementPlan? PendingPlan { get; internal init; }
}
