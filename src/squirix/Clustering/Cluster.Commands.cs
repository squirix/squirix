using System;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Clustering;

public sealed partial class Cluster
{
    /// <summary>Replaces the complete placement policy at the supplied catalog and policy revisions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> ApplyPlacementAsync(ApplyPlacementRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.ApplyPlacement, request, cancellationToken);
    }

    /// <summary>Pauses new plans while preserving accepted work and all other policy settings.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> PauseRebalancingAsync(PlacementRevision request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.PauseRebalancing, request, cancellationToken);
    }

    /// <summary>Resumes planning without changing observation mode or execution permissions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> ResumeRebalancingAsync(PlacementRevision request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.ResumeRebalancing, request, cancellationToken);
    }

    /// <summary>Registers a budget for one admitted volume without replacing any existing enrollment.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> EnrollPlacementHostAsync(EnrollPlacementHostRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.EnrollPlacementHost, request, cancellationToken);
    }

    internal Task<CommandResult> SubmitTransferLeadershipAsync(TransferLeadershipRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.TransferLeadership, request, cancellationToken);
    }

    internal Task<CommandResult> SubmitExpandAsync(ExpandRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.Expand, request, cancellationToken);
    }

    internal Task<CommandResult> SubmitMoveReplicaAsync(MoveReplicaRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.MoveReplica, request, cancellationToken);
    }

    internal Task<CommandResult> SubmitDeclareGroupAsync(DeclareGroupRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.DeclareGroup, request, cancellationToken);
    }

    internal Task<CommandResult> SubmitRebalanceAsync(RebalanceRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.Rebalance, request, cancellationToken);
    }
}
