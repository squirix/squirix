using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record ExpandCommand(ExpandRequest Request) : ICatalogEdit
{
    public Guid ClusterId => Request.ClusterId;

    public ClusterCommandResult? Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        command = null;
        if (Request.TargetGroupId == Guid.Empty)
            return GroupCommands.Refuse(state, ClusterCommandCode.InvalidRequest);
        if (GroupCommands.Expansion(state, Request.TargetGroupId) is { } retained)
            return retained;
        if (state.Revision != Request.ExpectedCatalogRevision)
            return GroupCommands.Refuse(state, ClusterCommandCode.RevisionChanged);
        if (state.Ranges!.Metadata.Policy.Revision != Request.ExpectedPolicyRevision)
            return GroupCommands.Refuse(state, ClusterCommandCode.PolicyRevisionChanged);

        command = GroupCommands.Expand(state, Request.TargetGroupId);
        return command == null ? GroupCommands.Refuse(state, ClusterCommandCode.ChangeRefused) : null;
    }
}
