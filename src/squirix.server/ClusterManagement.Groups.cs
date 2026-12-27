using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

public sealed partial class ClusterManagement
{
    /// <summary>Declares a data group. Acceptance alone does not establish readiness.</summary>
    /// <param name="request">The original request, including its identity on retries.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile after possible dispatch.</param>
    /// <returns>The retained operation on success, or the reason it could not be established.</returns>
    public Task<ClusterCommandResult> DeclareGroupAsync(DeclareGroupRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return SubmitAsync(new DeclareGroupCommand(request), cancellationToken);
    }

    /// <summary>Assigns a learner. Only a committed promotion completes the move.</summary>
    /// <param name="request">The original request, including its identity on retries.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile after possible dispatch.</param>
    /// <returns>The retained operation on success, or the reason it could not be established.</returns>
    public Task<ClusterCommandResult> MoveReplicaAsync(MoveReplicaRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return SubmitAsync(new MoveReplicaCommand(request), cancellationToken);
    }

    /// <summary>Starts or observes the expansion for the requested target group.</summary>
    /// <param name="request">The original request, including its identity on retries.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile after possible dispatch.</param>
    /// <returns>The retained operation on success, or the reason it could not be established.</returns>
    public Task<ClusterCommandResult> ExpandAsync(ExpandRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return SubmitAsync(new ExpandCommand(request), cancellationToken);
    }
}
