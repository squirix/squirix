using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class Cluster
{
    /// <summary>Replaces the complete placement policy at the supplied catalog and policy revisions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> ApplyPlacementAsync(ApplyPlacementRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(PlacementEdit.From(request), cancellationToken);
    }

    /// <summary>Pauses new plans while preserving accepted work and all other policy settings.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> PauseRebalancingAsync(RebalancingRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edit = PlacementEdit.From(request, true);
        return _handle.SubmitAsync(edit, cancellationToken);
    }

    /// <summary>Resumes planning without changing observation mode or execution permissions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> ResumeRebalancingAsync(RebalancingRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edit = PlacementEdit.From(request, false);
        return _handle.SubmitAsync(edit, cancellationToken);
    }

    /// <summary>Registers a budget for one admitted volume without replacing any existing enrollment.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> EnrollPlacementHostAsync(EnrollPlacementHostRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Capacity);
        ArgumentNullException.ThrowIfNull(request.ReservedResources);
        ArgumentNullException.ThrowIfNull(request.ReplicaDemand);
        ArgumentNullException.ThrowIfNull(request.ForegroundBudget);
        return _handle.SubmitAsync(PlacementEdit.From(request), cancellationToken);
    }

    /// <summary>Requests one placement evaluation. Poll the returned operation to observe the decision.</summary>
    /// <remarks>
    /// Requires <see cref="GenesisOptions.EnablePlacementEvaluations"/>. Keep both revisions and the operation ID unchanged on retries.
    /// The planner collects up to twelve fresh windows at the accepted revision before returning NoAction.
    /// A terminal Blocked result records the reason this pass stopped. For Proposed, track <see cref="Operation.PlacementOperationRef"/> separately.
    /// </remarks>
    /// <param name="request">The original operation identity and expected revisions, including on retries.</param>
    /// <param name="cancellationToken">Stops waiting without revoking an accepted evaluation.</param>
    /// <returns>The recorded evaluation or the reason admission failed.</returns>
    public Task<CommandResult> RebalanceAsync(RebalanceRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return _handle.SubmitAsync(new RebalanceCommand(request), cancellationToken);
    }
}
