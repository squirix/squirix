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
    public Task<CommandResult> RemoveNodeAsync(RemoveNodeRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        return CompleteAsync(
            request,
            static (cluster, command, token) => cluster.SubmitRemoveNodeAsync(command, token),
            request.ClusterId,
            OperationKind.NodeRemoval,
            request.OperationId,
            cancellationToken);
    }

    /// <summary>Submits the rebalance request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> RebalanceAsync(RebalanceRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        return CompleteAsync(
            request,
            static (cluster, command, token) => cluster.SubmitRebalanceAsync(command, token),
            request.ClusterId,
            OperationKind.PlacementEvaluation,
            request.OperationId,
            cancellationToken);
    }

    /// <summary>Submits the group creation request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> CreateGroupAsync(CreateGroupRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        return CompleteAsync(
            request,
            static (cluster, command, token) => cluster.SubmitCreateGroupAsync(command, token),
            request.ClusterId,
            OperationKind.GroupDeclaration,
            request.OperationId,
            cancellationToken);
    }

    /// <summary>Submits the move replica request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> MoveReplicaAsync(MoveReplicaRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        return CompleteAsync(
            request,
            static (cluster, command, token) => cluster.SubmitMoveReplicaAsync(command, token),
            request.ClusterId,
            OperationKind.ReplicaMove,
            request.OperationId,
            cancellationToken);
    }

    /// <summary>Submits the expand request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> ExpandAsync(ExpandRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        return CompleteAsync(
            request,
            static (cluster, command, token) => cluster.SubmitExpandAsync(command, token),
            request.ClusterId,
            OperationKind.Expansion,
            request.TargetGroupId,
            cancellationToken);
    }

    /// <summary>Submits the transfer leadership request and follows the recorded operation to its terminal decision.</summary>
    /// <param name="request">The original request, including the identity to retain for reconciliation.</param>
    /// <param name="cancellationToken">Stops waiting without undoing an accepted catalog change.</param>
    /// <returns>The recorded result, a refusal, or an unknown outcome when confirmation was lost.</returns>
    public Task<CommandResult> TransferLeadershipAsync(TransferLeadershipRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        return CompleteAsync(
            request,
            static (cluster, command, token) => cluster.SubmitTransferLeadershipAsync(command, token),
            request.ClusterId,
            OperationKind.LeadershipTransfer,
            request.OperationId,
            cancellationToken);
    }

    /// <summary>Looks up a retained operation using the reference returned in a result or event.</summary>
    /// <param name="operationRef">The stable reference from the original operation.</param>
    /// <param name="cancellationToken">Cancels the confirmed read.</param>
    /// <returns>The confirmed operation or the reason it is unavailable.</returns>
    public Task<OperationResult> GetOperationAsync(string operationRef, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(operationRef);
        return GetOperationAsync(new OperationQuery { OperationRef = operationRef, Confirmed = true }, cancellationToken);
    }

    /// <summary>Looks up the tracked operation without resubmitting a command whose outcome is uncertain.</summary>
    /// <param name="result">The original result from a command that records an operation.</param>
    /// <param name="cancellationToken">Cancels the confirmed lookup.</param>
    /// <returns>The exact retained operation, a unique request match, or the reason it could not be identified.</returns>
    public Task<OperationResult> GetOperationAsync(CommandResult result, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(result);
        return result.OperationRef is { } reference
            ? GetOperationAsync(reference, cancellationToken)
            : RecoverAsync(result.RecoveryQuery, cancellationToken);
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
            if (!Matches(read, operation.ClusterId, reference))
                return UnknownProgress(operation, reference, read.CatalogRevision);

            operation = read.Operation!;
            result = new CommandResult(operation)
            {
                RemovalStatus = operation.Kind == OperationKind.NodeRemoval
                    ? new NodeRemovalStatus(operation.Stage, operation.Reason ?? string.Empty, operation.RemainingGroups ?? 0, operation.TerminalRevision ?? operation.CatalogRevision)
                    : null,
            };
        }
    }

    private static bool Matches(OperationResult read, Guid clusterId, string reference) =>
        read is { IsSuccess: true, IsConfirmed: true } && read.Operation.ClusterId == clusterId &&
        string.Equals(read.Operation.OperationRef, reference, StringComparison.Ordinal);

    private static CommandResult UnknownProgress(Operation operation, string reference, ulong? revision) =>
        new(CommandCode.Unknown, operation.ClusterId, revision)
        {
            Operation = string.Equals(operation.OperationRef, reference, StringComparison.Ordinal) ? operation : null,
            PendingReference = reference,
        };

    private async Task<OperationResult> RecoverAsync(PageQuery? query, CancellationToken cancellationToken)
    {
        if (query == null)
            return new OperationResult(ReadStatus.InvalidOperationReference);

        var page = await GetOperationsAsync(query, cancellationToken).ConfigureAwait(false);
        return new OperationResult(page);
    }

    private async Task<CommandResult> CompleteAsync<TRequest>(
        TRequest request,
        Func<Cluster, TRequest, CancellationToken, Task<CommandResult>> submit,
        Guid clusterId,
        OperationKind kind,
        Guid identity,
        CancellationToken token)
    {
        var result = await submit(this, request, token).ConfigureAwait(false);
        var final = await WaitAsync(result, token).ConfigureAwait(false);
        if (kind != OperationKind.Expansion)
            final.RequestId = identity;
        if (final.Code == CommandCode.Unknown && final.OperationRef == null)
        {
            final.RecoveryQuery = new PageQuery
            {
                ExpectedClusterId = clusterId,
                OperationKind = kind,
                OperationId = final.RequestId,
                TargetGroupId = kind == OperationKind.Expansion ? identity : null,
                Confirmed = true,
                Limit = 1,
            };
        }

        return final;
    }
}
