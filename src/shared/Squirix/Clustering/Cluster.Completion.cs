using System;
using System.Threading;
using System.Threading.Tasks;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

public sealed partial class Cluster
{
    /// <summary>Submits the remove node request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> RemoveNodeAsync(RemoveNodeRequest request, CancellationToken cancellationToken = default) =>
        CompleteAsync(request, static (cluster, input, token) => cluster.SubmitRemoveNodeAsync(input, token), cancellationToken);

    /// <summary>Submits the rebalance request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> RebalanceAsync(RebalanceRequest request, CancellationToken cancellationToken = default) =>
        CompleteAsync(request, static (cluster, input, token) => cluster.SubmitRebalanceAsync(input, token), cancellationToken);

    /// <summary>Submits the declare group request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> DeclareGroupAsync(DeclareGroupRequest request, CancellationToken cancellationToken = default) =>
        CompleteAsync(request, static (cluster, input, token) => cluster.SubmitDeclareGroupAsync(input, token), cancellationToken);

    /// <summary>Submits the move replica request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> MoveReplicaAsync(MoveReplicaRequest request, CancellationToken cancellationToken = default) =>
        CompleteAsync(request, static (cluster, input, token) => cluster.SubmitMoveReplicaAsync(input, token), cancellationToken);

    /// <summary>Submits the expand request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> ExpandAsync(ExpandRequest request, CancellationToken cancellationToken = default) =>
        CompleteAsync(request, static (cluster, input, token) => cluster.SubmitExpandAsync(input, token), cancellationToken);

    /// <summary>Submits the transfer leadership request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> TransferLeadershipAsync(TransferLeadershipRequest request, CancellationToken cancellationToken = default) =>
        CompleteAsync(request, static (cluster, input, token) => cluster.SubmitTransferLeadershipAsync(input, token), cancellationToken);

    /// <summary>Looks up a retained operation using the reference returned in a result or event.</summary>
    /// <param name="operationRef">The stable reference from the original operation.</param>
    /// <param name="cancellationToken">Cancels the confirmed read.</param>
    /// <returns>The confirmed operation or the reason it is unavailable.</returns>
    public Task<OperationResult> GetOperationAsync(string operationRef, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationRef);
        return GetOperationAsync(new OperationQuery { OperationRef = operationRef, Confirmed = true }, cancellationToken);
    }

    internal async Task<CommandResult> WaitAsync(CommandResult result, CancellationToken token)
    {
        if (result.Operation is not { } operation)
            return result;

        var reference = operation.OperationRef;
        while (true)
        {
            if (operation.IsTerminal)
            {
                if (operation.PlacementOperationRef is not { } child || operation.Kind != OperationKind.PlacementEvaluation)
                    return result;

                reference = child;
            }
            else if (operation.Status is OperationState.Unknown or OperationState.Blocked)
            {
                return result;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), TimeProvider.System, token).ConfigureAwait(false);
            var read = await ReadProgressAsync(reference, token).ConfigureAwait(false);
            if (!read.IsSuccess || !read.IsConfirmed || read.Operation.ClusterId != operation.ClusterId ||
                !string.Equals(read.Operation.OperationRef, reference, StringComparison.Ordinal))
                return new CommandResult(CommandCode.Unknown, operation.ClusterId, read.CatalogRevision) { Operation = operation };

            operation = read.Operation;
            result = new CommandResult(operation)
            {
                RemovalStatus = operation.Kind == OperationKind.NodeRemoval
                    ? new NodeRemovalStatus(operation.Stage, operation.Reason ?? string.Empty, operation.RemainingGroups ?? 0, operation.TerminalRevision ?? operation.CatalogRevision)
                    : null,
            };
        }
    }

    private Task<CommandResult> CompleteAsync<T>(T request, Func<Cluster, T, CancellationToken, Task<CommandResult>> submit, CancellationToken token)
        where T : class
    {
        ArgumentNullException.ThrowIfNull(request);
        token.ThrowIfCancellationRequested();
        return SubmitAndWaitAsync(request, submit, token);
    }

    private async Task<CommandResult> SubmitAndWaitAsync<T>(T request, Func<Cluster, T, CancellationToken, Task<CommandResult>> submit, CancellationToken token)
    {
        var result = await submit(this, request, token).ConfigureAwait(false);
        var final = await WaitAsync(result, token).ConfigureAwait(false);
        final.RequestId = request switch
        {
            RemoveNodeRequest removal => removal.OperationId,
            DeclareGroupRequest declaration => declaration.OperationId,
            RebalanceRequest evaluation => evaluation.OperationId,
            TransferLeadershipRequest transfer => transfer.OperationId,
            MoveReplicaRequest move => move.OperationId,
            _ => result.Operation?.OperationId,
        };
        return final;
    }
}
