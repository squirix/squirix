using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>A published prefix transfer still supplementing the base route. Key boundaries are private.</summary>
public sealed class PartialTransfer
{
    internal PartialTransfer(in RangeCatalogOverlay overlay)
    {
        RangeId = overlay.Parent;
        OwnershipEpoch = overlay.Epoch;
        SourceGroupId = overlay.Source;
        TargetGroupId = overlay.Target;
        PlanId = overlay.Plan;
        AttemptId = overlay.Attempt;
        DecisionRevision = overlay.Decision;
    }

    /// <summary>Gets the base range.</summary>
    public Guid RangeId { get; }

    /// <summary>Gets the base epoch.</summary>
    public ulong OwnershipEpoch { get; }

    /// <summary>Gets the base owner.</summary>
    public Guid SourceGroupId { get; }

    /// <summary>Gets the prefix owner.</summary>
    public Guid TargetGroupId { get; }

    /// <summary>Gets the plan identifier.</summary>
    public Guid PlanId { get; }

    /// <summary>Gets the batch identifier.</summary>
    public Guid AttemptId { get; }

    /// <summary>Gets the decision revision.</summary>
    public ulong DecisionRevision { get; }
}
