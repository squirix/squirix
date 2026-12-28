using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

public sealed partial class ClusterManagement
{
    /// <summary>Replaces the complete placement policy at the supplied catalog and policy revisions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<ClusterCommandResult> ApplyPlacementAsync(ApplyPlacementRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(PlacementEdit.From(request), cancellationToken);
    }

    /// <summary>Pauses new plans while preserving accepted work and all other policy settings.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<ClusterCommandResult> PauseRebalancingAsync(PauseRebalancingRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edit = new PlacementEdit(request.ClusterId, request.ExpectedCatalogRevision, PolicyRevision: request.ExpectedPolicyRevision, Paused: true);
        return _handle.SubmitAsync(edit, cancellationToken);
    }

    /// <summary>Resumes planning without changing observation mode or execution permissions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<ClusterCommandResult> ResumeRebalancingAsync(ResumeRebalancingRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edit = new PlacementEdit(request.ClusterId, request.ExpectedCatalogRevision, PolicyRevision: request.ExpectedPolicyRevision, Paused: false);
        return _handle.SubmitAsync(edit, cancellationToken);
    }

    /// <summary>Registers a budget for one admitted volume without replacing any existing enrollment.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<ClusterCommandResult> EnrollPlacementHostAsync(EnrollPlacementHostRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Capacity);
        ArgumentNullException.ThrowIfNull(request.ReservedResources);
        ArgumentNullException.ThrowIfNull(request.ReplicaDemand);
        ArgumentNullException.ThrowIfNull(request.ForegroundBudget);
        return _handle.SubmitAsync(PlacementEdit.From(request), cancellationToken);
    }

    /// <summary>Requests one planner pass. Poll the returned operation to observe the decision.</summary>
    /// <remarks>
    /// Requires <see cref="ClusterGenesisOptions.EnablePlacementEvaluations"/>. Keep both revisions and the operation ID unchanged on retries.
    /// Acceptance resets the planner's consecutive sampling history. A single fresh window can therefore produce NoAction.
    /// A terminal Blocked result records the reason this pass stopped. For Proposed, track <see cref="ClusterOperation.PlacementOperationRef"/> separately.
    /// </remarks>
    /// <param name="request">The original operation identity and expected revisions, including on retries.</param>
    /// <param name="cancellationToken">Stops waiting without revoking an accepted evaluation.</param>
    /// <returns>The recorded evaluation or the reason admission failed.</returns>
    public Task<ClusterCommandResult> RebalanceAsync(RebalanceRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(new RebalanceCommand(request), cancellationToken);
    }
}
