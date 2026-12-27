using System;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record DeclareGroupCommand(DeclareGroupRequest Request) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public ClusterCommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        if (Request.Voters.IsDefault || Request.Voters.Length is < 3 or > 5)
            return GroupCommands.Refuse(state, ClusterCommandCode.InvalidRequest);

        var names = ImmutableArray.CreateBuilder<string>(Request.Voters.Length);
        foreach (var voter in Request.Voters)
        {
            if (voter == null || !CatalogNodeIdentity.IsValidNodeId(voter.NodeId) || voter.Incarnation == Guid.Empty)
                return GroupCommands.Refuse(state, ClusterCommandCode.InvalidAdmission);

            names.Add(voter.NodeId);
        }

        CatalogGroupPlan plan;
        try
        {
            plan = RangeGroupAllocation.CreateOnline(ClusterId, Request.OperationId, Request.PreferredLeaderId, names.MoveToImmutable());
        }
        catch (InvalidDataException)
        {
            return GroupCommands.Refuse(state, ClusterCommandCode.InvalidRequest);
        }

        var retained = GroupCommands.Declaration(state, plan);
        if (!Matches(state.Membership!, retained != null))
            return GroupCommands.Refuse(state, retained == null ? ClusterCommandCode.InvalidAdmission : ClusterCommandCode.OperationConflict);

        if (retained != null)
            return retained;

        command = GroupCommands.Declare(state, plan);
        return command == null ? GroupCommands.Refuse(state, ClusterCommandCode.ChangeRefused) : null;
    }

    private bool Matches(CatalogMembership members, bool historical)
    {
        foreach (var voter in Request.Voters)
        {
            var admission = historical ? members.HistoricalAdmission(voter.NodeId) : members.FindAdmission(voter.NodeId);
            if (admission?.Node.Incarnation != voter.Incarnation)
                return false;
        }

        return true;
    }
}
