using System;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record TransferLeadershipCommand(TransferLeadershipRequest Request) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public CommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        var target = Request.Target;
        if (target == null || !CatalogNodeIdentity.IsValidNodeId(target.NodeId) || target.Incarnation == Guid.Empty ||
            Request.OperationId == Guid.Empty || Request.GroupId == Guid.Empty || Request.ExpectedTerm is 0 or ulong.MaxValue || Request.ExpectedVotingConfigurationIndex == 0)
            return GroupCommands.Refuse(state, CommandCode.InvalidRequest);

        var metadata = state.Ranges!.Metadata;
        return metadata switch
        {
            { Transfers.IsDefault: true } => GroupCommands.Refuse(state, CommandCode.CapabilityUnavailable),
            _ when Resolve(state) is { } retained => retained,
            { Placement.Pending: not null } or { Removal: not null } or { Expansion.Completed: 0 } => GroupCommands.Refuse(state, CommandCode.PlacementBusy),
            _ => CheckTarget(state, target),
        };
    }

    internal static RangePlacementIntent? PlanTransfer(CatalogCheckpoint state, TransferLeadershipRequest request, RangeObservation[] samples, TimeProvider clock)
    {
        try
        {
            var frame = new RangePlacementFrame();
            if (!RangeObservationSet.Valid(state, samples, clock) || !frame.TryLoad(state, samples) ||
                frame.Leader(request.GroupId) is not { } source || frame.LeaderTerm(request.GroupId) != request.ExpectedTerm ||
                state.Membership?.FindNode(source) is not { } leader)
                return null;

            var ranges = state.Ranges!;
            var plan = new RangePlacementIntent(
                Guid.NewGuid(),
                ranges.Metadata.Policy.Revision,
                ranges.Revision,
                RangePlacementKind.Leader,
                request.GroupId,
                Guid.Empty,
                request.Target.NodeId,
                0,
                Guid.Empty,
                source,
                0,
                0,
                0,
                0,
                0,
                30,
                request.ExpectedTerm)
            {
                Manual = new ManualLeadership(request.OperationId, leader.Incarnation, request.Target.Incarnation, request.ExpectedVotingConfigurationIndex),
            };
            return plan.Manual.Current(state, plan) && RangePlacementAdmission.Check(state, plan, samples, clock) == RangePlacementAdmission.Veto.None ? plan : null;
        }
        catch (OverflowException)
        {
            return null;
        }
    }

    internal static Operation Project(CatalogCheckpoint state, LeadershipReceipt receipt)
    {
        var plan = receipt.Plan;
        var binding = plan.Manual!;
        var key = new OperationKey(state.ClusterId, OperationKind.LeadershipTransfer, binding.OperationId, receipt.Accepted);
        var status = receipt.Outcome?.Result switch
        {
            null => OperationState.Accepted,
            RangeLeadershipResult.Elected => OperationState.Completed,
            _ => OperationState.Rejected,
        };
        return new Operation(in key, state.Revision, status, receipt.Outcome is { } outcome ? Enum.GetName(outcome.Result)! : "Pending")
        {
            GroupId = plan.Group,
            NodeId = plan.Target,
            Incarnation = binding.TargetIncarnation,
            Placement = new PlacementPlan(plan, receipt.Accepted),
            VotingConfigurationIndex = binding.Configuration,
            TerminalRevision = receipt.Completed == 0 ? null : receipt.Completed,
            WinnerNodeId = receipt.Outcome?.Winner,
            ElectionTerm = receipt.Outcome?.Term,
        };
    }

    internal CommandResult? Resolve(CatalogCheckpoint state)
    {
        foreach (var receipt in state.Ranges!.Metadata.Transfers)
        {
            var plan = receipt.Plan;
            var binding = plan.Manual!;
            if (binding.OperationId != Request.OperationId)
                continue;

            var matches = plan.Group == Request.GroupId && plan.LeaderTerm == Request.ExpectedTerm && binding.Configuration == Request.ExpectedVotingConfigurationIndex &&
                          binding.TargetIncarnation == Request.Target.Incarnation && string.Equals(plan.Target, Request.Target.NodeId, StringComparison.Ordinal);
            return matches
                ? new CommandResult(Project(state, receipt))
                : GroupCommands.Refuse(state, CommandCode.OperationConflict);
        }

        return null;
    }

    private CommandResult? CheckTarget(CatalogCheckpoint state, NodeReference target) =>
        state.Membership?.FindNode(target.NodeId)?.Incarnation != target.Incarnation
            ? GroupCommands.Refuse(state, CommandCode.InvalidAdmission)
            : CheckConfiguration(state);

    private CommandResult? CheckConfiguration(CatalogCheckpoint state) =>
        state.Ranges!.Metadata.Transfers.Length >= LeadershipReceipt.Limit || RangeDecisionLedger.Configuration(state, Request.GroupId) != Request.ExpectedVotingConfigurationIndex
            ? GroupCommands.Refuse(state, CommandCode.ChangeRefused)
            : null;
}
