using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class Cluster
{
    internal Task<CommandResult> SubmitTransferLeadershipAsync(TransferLeadershipRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SubmitAsync(new TransferLeadershipCommand(request), cancellationToken);
    }

    internal Task<CommandResult> SubmitExpandAsync(ExpandRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SubmitAsync(new ExpandCommand(request), cancellationToken);
    }

    internal Task<CommandResult> SubmitMoveReplicaAsync(MoveReplicaRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SubmitAsync(new MoveReplicaCommand(request), cancellationToken);
    }

    internal Task<CommandResult> SubmitDeclareGroupAsync(DeclareGroupRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SubmitAsync(new DeclareGroupCommand(request), cancellationToken);
    }
}
