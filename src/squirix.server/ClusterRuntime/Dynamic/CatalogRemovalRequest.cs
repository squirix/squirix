using System;
using System.Collections.Immutable;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Previews one node evacuation against a committed snapshot without issuing any voting changes.</summary>
/// <param name="ClusterId">Expected cluster.</param>
/// <param name="OperationId">Stable operator request identity.</param>
/// <param name="NodeId">Admitted node to retire.</param>
/// <param name="Incarnation">Expected disk incarnation.</param>
internal sealed record CatalogRemovalRequest(Guid ClusterId, Guid OperationId, string NodeId, Guid Incarnation)
{
    internal enum Refusal
    {
        /// <summary>Every affected group can be evacuated.</summary>
        None = 0,

        /// <summary>The request does not match the admitted disk or cluster.</summary>
        InvalidIdentity = 1,

        /// <summary>Placement information is unavailable.</summary>
        CatalogNotReady = 2,

        /// <summary>Another transition must finish first.</summary>
        PlacementBusy = 3,

        /// <summary>No eligible host can accommodate a data replica.</summary>
        InsufficientDataCapacity = 4,

        /// <summary>No admitted identity can replace the catalog vote.</summary>
        NoMetadataReplacement = 5,

        /// <summary>The request ID is bound to another target.</summary>
        ConflictingOperation = 6,

        /// <summary>A newer catalog revision must be evaluated before retrying.</summary>
        RevisionChanged = 7,
    }

    internal Refusal Preview(CatalogCheckpoint state, GenesisManifest manifest, out ImmutableArray<CatalogLearnerPlan> steps)
    {
        steps = [];
        if (ClusterId != state.ClusterId || ClusterId != manifest.ClusterId || OperationId == Guid.Empty || Incarnation == Guid.Empty ||
            !CatalogNodeIdentity.IsValidNodeId(NodeId) || state.Membership?.HistoricalAdmission(NodeId)?.Node.Incarnation != Incarnation)
            return Refusal.InvalidIdentity;

        if (state.Groups == null || state.Ranges?.Metadata.Budget is not { } budget)
            return Refusal.CatalogNotReady;

        if (Previous(state.Membership, state.Ranges.Metadata.Removal, out steps) is { } previous)
            return previous;

        var metadata = state.Ranges.Metadata;
        if (metadata.Placement.Pending != null || metadata.Expansion is { Completed: 0 } || CatalogMetadataLearners.Pending(state.MetadataLearners) != null ||
            state.MetadataVoting is { Voters.Length: not GenesisManifest.MetadataVoters })
            return Refusal.PlacementBusy;

        var planned = ImmutableArray.CreateBuilder<CatalogLearnerPlan>();
        var result = PlanReplicas(state, budget, planned);
        if (result != Refusal.None)
            return result;

        if ((state.MetadataVoting?.CanVote(NodeId) ?? manifest.IsVoter(NodeId)) && !TryReplaceMetadata(state, manifest, planned))
            return Refusal.NoMetadataReplacement;

        steps = planned.ToImmutable();
        return Refusal.None;
    }

    private Refusal? Previous(CatalogMembership members, CatalogRemoval? removal, out ImmutableArray<CatalogLearnerPlan> steps)
    {
        steps = [];
        foreach (var completed in members.Retirements)
        {
            if (completed.Removal.Request.OperationId != OperationId)
                continue;
            if (completed.Removal.Request != this)
                return Refusal.ConflictingOperation;

            steps = completed.Removal.Steps;
            return Refusal.None;
        }

        if (members.IsRetired(NodeId))
            return Refusal.InvalidIdentity;

        if (removal != null)
        {
            if (removal.Request != this)
                return removal.Request.OperationId == OperationId ? Refusal.ConflictingOperation : Refusal.PlacementBusy;

            steps = removal.Steps;
            return Refusal.None;
        }

        return null;
    }

    private Refusal PlanReplicas(CatalogCheckpoint state, RangePlacementBudget budget, ImmutableArray<CatalogLearnerPlan>.Builder planned)
    {
        foreach (var placement in state.Groups!.Placements)
        {
            var group = placement.Plan.GroupId;
            if (RangeGroupLifecycle.IsRetired(state, group))
                continue;
            if (placement.Learner is { Promotion: null } || placement.Proof == null)
                return Refusal.PlacementBusy;
            if (!placement.EffectiveVoters.AsSpan().Contains(NodeId))
                continue;
            if (RangeGroupLifecycle.IsDraining(state, group) || RangeDecisionLedger.Uses(state, group))
                return Refusal.PlacementBusy;
            if (!TryReserveReplica(state, budget, group, planned))
                return Refusal.InsufficientDataCapacity;
        }

        return Refusal.None;
    }

    private bool TryReplaceMetadata(CatalogCheckpoint state, GenesisManifest manifest, ImmutableArray<CatalogLearnerPlan>.Builder planned)
    {
        var id = RangeGroupAllocation.RemovalStepId(OperationId, ClusterId, true);
        foreach (var member in state.Membership!.Admissions)
        {
            var plan = new CatalogLearnerPlan(id, ClusterId, member.Node.NodeId, NodeId);
            if (!CatalogMetadataLearners.CanAssign(state, plan, manifest))
                continue;

            planned.Add(plan);
            return true;
        }

        return false;
    }

    private bool TryReserveReplica(CatalogCheckpoint state, RangePlacementBudget budget, Guid group, ImmutableArray<CatalogLearnerPlan>.Builder planned)
    {
        var id = RangeGroupAllocation.RemovalStepId(OperationId, group, false);
        foreach (var host in budget.Hosts)
        {
            var plan = new CatalogLearnerPlan(id, group, host.NodeId, NodeId);
            if (!budget.AllowsRemovalStep(state, plan, planned))
                continue;

            planned.Add(plan);
            return true;
        }

        return false;
    }
}
