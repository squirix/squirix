using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Clustering;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Immutable drain plan. Progress comes only from committed learner and promotion records.</summary>
/// <param name="Request">Original request, including the target disk identity.</param>
/// <param name="Revision">Log position accepting the plan.</param>
/// <param name="Steps">Ordered data replacements followed by the optional metadata replacement.</param>
internal sealed record CatalogRemoval(CatalogRemovalRequest Request, ulong Revision, ImmutableArray<CatalogLearnerPlan> Steps)
{
    internal static void ValidateSuccessor(CatalogRemoval? current, CatalogCheckpoint checkpoint, ulong previous)
    {
        var next = checkpoint.Ranges?.Metadata.Removal;
        if (next != null && next.Revision <= previous && !next.SameAs(current))
            throw new InvalidDataException("A checkpoint changed the committed node removal.");

        if (checkpoint.Membership != null)
        {
            foreach (var item in checkpoint.Membership.Retirements)
            {
                if (item.Revision > previous && item.Removal.Revision <= previous && !item.Removal.SameAs(current))
                    throw new InvalidDataException("A retirement lacks its prior removal request.");
                if (item.Removal.SameAs(current))
                    return;
            }
        }

        if (current?.SameAs(next) == false)
            throw new InvalidDataException("A checkpoint lost the committed node removal.");
    }

    internal bool Allows(CatalogCheckpoint state, CatalogLogCommand command) => command.Operation switch
    {
        CatalogOperation.AssignLearner or CatalogOperation.AssignMetadataLearner =>
            NextAssignment(state) is { } next && next.Operation == command.Operation && next.Learner == command.Learner,
        CatalogOperation.DeclareGroup or CatalogOperation.PlacementIntent or CatalogOperation.TransferLeadership or CatalogOperation.BeginRemoval => false,
        CatalogOperation.Range => command.Range!.Action switch
        {
            RangeCatalogAction.AssignReplica or RangeCatalogAction.Expand or RangeCatalogAction.Drain or RangeCatalogAction.Retire => false,
            RangeCatalogAction.Reserve => !TouchesPending(state, command.Range.Change!.Parents) && !TouchesPending(state, command.Range.Change.Successors),
            RangeCatalogAction.Grant when command.Range.Result == null => !TouchesPending(state, command.Range.Grant!.Donor, command.Range.Grant.Recipient),
            _ => true,
        },
        _ => true,
    };

    internal bool CanFinish(CatalogCheckpoint state)
    {
        if (state.Ranges?.Metadata.Placement.Pending != null || CatalogMetadataLearners.Pending(state.MetadataLearners) != null ||
            state.MetadataVoting is { Voters.Length: not GenesisManifest.MetadataVoters } || !CompletedBefore(state, ulong.MaxValue))
            return false;

        foreach (var step in Steps)
        {
            if (!IsMetadata(step) && RangeDecisionLedger.Uses(state, step.GroupId))
                return false;
        }

        return true;
    }

    internal bool CompletedBefore(CatalogCheckpoint state, ulong index)
    {
        if (Steps.IsDefault || state.Groups == null || state.MetadataVoting?.CanVote(Request.NodeId) == true)
            return false;

        if (state.MetadataVoting == null)
        {
            var admissions = state.Membership!.Admissions;
            for (var i = 0; i < GenesisManifest.MetadataVoters; i++)
            {
                if (string.Equals(admissions[i].Node.NodeId, Request.NodeId, StringComparison.Ordinal))
                    return false;
            }
        }

        foreach (var placement in state.Groups.Placements)
        {
            if (!RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId) && placement.IsAssigned(Request.NodeId))
                return false;
        }

        return HasProofs(state, index);
    }

    internal CatalogLogCommand? NextAssignment(CatalogCheckpoint state)
    {
        foreach (var step in Steps)
        {
            var metadata = IsMetadata(step);
            if (Assignment(state, step, metadata) is { } assignment)
            {
                if (assignment.Promotion == null)
                    return null;

                continue;
            }

            var operation = metadata ? CatalogOperation.AssignMetadataLearner : CatalogOperation.AssignLearner;
            return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, operation, null, null, null, Learner: step);
        }

        return CanFinish(state)
            ? new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.FinishRemoval, null, null, null, Removal: new CatalogRemovalIntent(state.Revision, Request))
            : null;
    }

    internal NodeRemovalStatus Progress(CatalogCheckpoint state)
    {
        for (var i = 0; i < Steps.Length; i++)
        {
            var step = Steps[i];
            var metadata = IsMetadata(step);
            var learner = Assignment(state, step, metadata);
            if (learner?.Promotion != null)
                continue;

            var wait = learner switch
            {
                null => "Assignment",
                { Proof: null } => "LearnerCatchUp",
                _ => "FinalVoterConfiguration",
            };
            return new NodeRemovalStatus(metadata ? "Catalog" : "Data", $"{wait} {step.GroupId:D} {step.CandidateNodeId}", Steps.Length - i, state.Revision);
        }

        return new NodeRemovalStatus("Retiring", CanFinish(state) ? "CatalogCommit" : "ActiveReferences", 0, state.Revision);
    }

    internal bool SameAs(CatalogRemoval? other) => other != null && other.Request == Request && other.Revision == Revision && Steps.AsSpan().SequenceEqual(other.Steps.AsSpan());

    internal void Validate(CatalogCheckpoint state)
    {
        if (Request == null || Request.ClusterId != state.ClusterId || Request.OperationId == Guid.Empty || Revision == 0 || Revision > state.Revision ||
            Steps.IsDefault || !CatalogNodeIdentity.IsValidNodeId(Request.NodeId) || state.Membership?.FindNode(Request.NodeId)?.Incarnation != Request.Incarnation ||
            state.Groups == null || state.Ranges is not { Revision: > 0, Metadata.Placement.Pending: null })
            throw new InvalidDataException("A node removal requires its original admitted volume and placement.");

        var groups = ValidateSteps(state);
        foreach (var placement in state.Groups.Placements)
        {
            if (placement.IsAssigned(Request.NodeId) && !RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId) && !groups.Contains(placement.Plan.GroupId))
                throw new InvalidDataException("A live replica is missing from its evacuation plan.");
        }
    }

    private static CatalogLearnerAssignment? Assignment(CatalogCheckpoint state, CatalogLearnerPlan step, bool metadata)
    {
        if (!metadata)
        {
            var placement = state.Groups!.FindPlacement(step.GroupId);
            if (placement == null)
                return null;

            foreach (var prior in placement.PriorLearners)
            {
                if (prior.Plan == step)
                    return prior;
            }

            var learner = placement.Learner;
            return learner?.Plan == step ? learner : null;
        }

        foreach (var candidate in state.MetadataLearners)
        {
            if (candidate.Plan == step)
                return candidate;
        }

        return null;
    }

    private bool HasProofs(CatalogCheckpoint state, ulong index)
    {
        var previous = Revision;
        foreach (var step in Steps)
        {
            if (step == null || !string.Equals(step.ReplacedNodeId, Request.NodeId, StringComparison.Ordinal))
                return false;

            var metadata = IsMetadata(step);
            if (step.OperationId != RangeGroupAllocation.RemovalStepId(Request.OperationId, step.GroupId, metadata) ||
                Assignment(state, step, metadata) is not { Promotion: not null } learner || learner.Revision <= previous || learner.PromotionRevision >= index)
                return false;

            previous = learner.PromotionRevision;
        }

        return true;
    }

    private HashSet<Guid> ValidateSteps(CatalogCheckpoint state)
    {
        var groups = new HashSet<Guid>();
        var through = Revision;
        foreach (var step in Steps)
        {
            if (step == null || !string.Equals(step.ReplacedNodeId, Request.NodeId, StringComparison.Ordinal) ||
                string.IsNullOrEmpty(step.CandidateNodeId) || !state.Membership!.Contains(step.CandidateNodeId) ||
                string.Equals(step.CandidateNodeId, Request.NodeId, StringComparison.Ordinal))
                throw new InvalidDataException("Invalid node removal participant.");

            var metadata = IsMetadata(step);
            if (metadata ? step != Steps[^1] : !ValidDataStep(state, step, groups))
                throw new InvalidDataException("Invalid evacuation group or replacement order.");

            var assignment = Assignment(state, step, metadata);
            if (assignment != null && (through == 0 || assignment.Revision <= through))
                throw new InvalidDataException("A replacement preceded its committed predecessor.");

            through = assignment?.PromotionRevision ?? 0;
        }

        return groups;
    }

    private bool IsMetadata(CatalogLearnerPlan step) =>
        step.GroupId == Request.ClusterId && step.OperationId == RangeGroupAllocation.RemovalStepId(Request.OperationId, Request.ClusterId, true);

    private bool TouchesPending(CatalogCheckpoint state, ImmutableArray<RangeRoute> routes)
    {
        foreach (var route in routes)
        {
            if (TouchesPending(state, route.Owner))
                return true;
        }

        return false;
    }

    private bool TouchesPending(CatalogCheckpoint state, Guid first, Guid second = default)
    {
        foreach (var step in Steps)
        {
            if ((step.GroupId == first || step.GroupId == second) && !IsMetadata(step) && Assignment(state, step, false)?.Promotion == null)
                return true;
        }

        return false;
    }

    private bool ValidDataStep(CatalogCheckpoint state, CatalogLearnerPlan step, HashSet<Guid> groups) =>
        groups.Add(step.GroupId) && step.OperationId == RangeGroupAllocation.RemovalStepId(Request.OperationId, step.GroupId, false) &&
        state.Groups!.FindPlacement(step.GroupId) is { } placement && (placement.Learner?.Plan == step || placement.CanAssign(step, state.Membership!));
}
