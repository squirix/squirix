using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A published prefix transfer still supplementing the base route. Key boundaries are private.</summary>
public sealed partial class PartialTransfer
{
    /// <summary>Gets the base range.</summary>
    [JsonInclude]
    public Guid RangeId { get; internal init; }

    /// <summary>Gets the base epoch.</summary>
    [JsonInclude]
    public ulong OwnershipEpoch { get; internal init; }

    /// <summary>Gets the base owner.</summary>
    [JsonInclude]
    public Guid SourceGroupId { get; internal init; }

    /// <summary>Gets the prefix owner.</summary>
    [JsonInclude]
    public Guid TargetGroupId { get; internal init; }

    /// <summary>Gets the plan identifier.</summary>
    [JsonInclude]
    public Guid PlanId { get; internal init; }

    /// <summary>Gets the batch identifier.</summary>
    [JsonInclude]
    public Guid AttemptId { get; internal init; }

    /// <summary>Gets the decision revision.</summary>
    [JsonInclude]
    public ulong DecisionRevision { get; internal init; }
}
