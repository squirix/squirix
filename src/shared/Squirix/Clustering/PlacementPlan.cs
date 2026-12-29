using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>An accepted placement action awaiting completion.</summary>
public sealed partial class PlacementPlan
{
    /// <summary>Gets the planner operation identifier.</summary>
    [JsonInclude]
    public Guid OperationId { get; internal init; }

    /// <summary>Gets the catalog revision that admitted this action.</summary>
    [JsonInclude]
    public ulong AcceptedRevision { get; internal init; }

    /// <summary>Gets the affected group.</summary>
    [JsonInclude]
    public Guid SourceGroupId { get; internal init; }

    /// <summary>Gets the affected range, if applicable.</summary>
    [JsonInclude]
    public Guid? RangeId { get; internal init; }

    /// <summary>Gets the planned change.</summary>
    [JsonInclude]
    public PlacementAction Action { get; internal init; }

    /// <summary>Gets the originating node for replica and leader changes.</summary>
    [JsonInclude]
    public string? SourceNodeId { get; internal init; }

    /// <summary>Gets the destination node for replica and leader changes.</summary>
    [JsonInclude]
    public string? TargetNodeId { get; internal init; }

    /// <summary>Gets the destination group for range changes.</summary>
    [JsonInclude]
    public Guid? TargetGroupId { get; internal init; }
}
