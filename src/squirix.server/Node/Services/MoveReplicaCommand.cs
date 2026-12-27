using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record MoveReplicaCommand(MoveReplicaRequest Request) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public ClusterCommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        var target = Request.Target;
        var voter = Request.ReplacedVoter;
        if (target == null || voter == null || !CatalogNodeIdentity.IsValidNodeId(target.NodeId) || !CatalogNodeIdentity.IsValidNodeId(voter.NodeId) ||
            Request.OperationId == Guid.Empty || Request.GroupId == Guid.Empty || string.Equals(target.NodeId, voter.NodeId, StringComparison.Ordinal))
            return GroupCommands.Refuse(state, ClusterCommandCode.InvalidRequest);

        var plan = new CatalogLearnerPlan(Request.OperationId, Request.GroupId, target.NodeId, voter.NodeId);
        var retained = GroupCommands.Assignment(state, plan);
        var members = state.Membership!;
        var candidate = retained == null ? members.FindAdmission(target.NodeId) : members.HistoricalAdmission(target.NodeId);
        var replaced = retained == null ? members.FindAdmission(voter.NodeId) : members.HistoricalAdmission(voter.NodeId);
        if (Request.AdmissionId == Guid.Empty || candidate?.OperationId != Request.AdmissionId || candidate.Node.Incarnation != target.Incarnation ||
            replaced?.Node.Incarnation != voter.Incarnation)
            return GroupCommands.Refuse(state, retained == null ? ClusterCommandCode.InvalidAdmission : ClusterCommandCode.OperationConflict);
        if (retained != null)
            return retained;
        if (state.Revision != Request.ExpectedCatalogRevision)
            return GroupCommands.Refuse(state, ClusterCommandCode.RevisionChanged);
        if (state.Ranges!.Metadata.Budget is not { } budget || PlacementHost.Find(budget, target.NodeId)?.Incarnation != target.Incarnation)
            return GroupCommands.Refuse(state, ClusterCommandCode.InvalidAdmission);

        command = GroupCommands.Assign(state, plan, Request.ExpectedCatalogRevision);
        return command == null ? GroupCommands.Refuse(state, ClusterCommandCode.ChangeRefused) : null;
    }
}
