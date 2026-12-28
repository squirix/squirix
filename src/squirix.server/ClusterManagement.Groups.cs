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
        return _handle.SubmitAsync(new DeclareGroupCommand(request), cancellationToken);
    }

    /// <summary>Assigns a learner. Only a committed promotion completes the move.</summary>
    /// <param name="request">The original request, including its identity on retries.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile after possible dispatch.</param>
    /// <returns>The retained operation on success, or the reason it could not be established.</returns>
    public Task<ClusterCommandResult> MoveReplicaAsync(MoveReplicaRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(new MoveReplicaCommand(request), cancellationToken);
    }

    /// <summary>Starts or observes the expansion for the requested target group.</summary>
    /// <param name="request">The original request, including its identity on retries.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile after possible dispatch.</param>
    /// <returns>The retained operation on success, or the reason it could not be established.</returns>
    public Task<ClusterCommandResult> ExpandAsync(ExpandRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(new ExpandCommand(request), cancellationToken);
    }

    /// <summary>Requests an election favoring a caught-up voter. Acceptance does not guarantee election.</summary>
    /// <remarks>
    /// Requires <see cref="ClusterGenesisOptions.EnableLeadershipTransfers"/> and an eligible data voter.
    /// Retry with the original term, voting index and target incarnation. Read <see cref="ClusterOperation.WinnerNodeId"/> and
    /// <see cref="ClusterOperation.ElectionTerm"/> for the observed election result.
    /// </remarks>
    /// <param name="request">The original request, including its identity on retries.</param>
    /// <param name="cancellationToken">Stops waiting without revoking an accepted transfer.</param>
    /// <returns>The recorded operation or the reason admission failed.</returns>
    public Task<ClusterCommandResult> TransferLeadershipAsync(TransferLeadershipRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(new TransferLeadershipCommand(request), cancellationToken);
    }
}
