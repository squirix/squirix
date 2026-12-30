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
    public Task<CommandResult> SetPlacementPolicyAsync(SetPlacementPolicyRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SubmitAsync(PlacementEdit.From(request), cancellationToken);
    }

    /// <summary>Pauses new plans while preserving accepted work and all other policy settings.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> PauseRebalancingAsync(PlacementRevision request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edit = PlacementEdit.From(request, true);
        return this.SubmitAsync(edit, cancellationToken);
    }

    /// <summary>Resumes planning without changing observation mode or execution permissions.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> ResumeRebalancingAsync(PlacementRevision request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var edit = PlacementEdit.From(request, false);
        return this.SubmitAsync(edit, cancellationToken);
    }

    /// <summary>Registers a budget for one admitted volume without replacing any existing enrollment.</summary>
    /// <param name="request">The desired change and its original preconditions.</param>
    /// <param name="cancellationToken">Cancels the request. Reconcile with a confirmed read after possible dispatch.</param>
    /// <returns>The outcome and the revision attributable to this request, if any.</returns>
    public Task<CommandResult> EnrollNodeAsync(EnrollNodeRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Capacity);
        ArgumentNullException.ThrowIfNull(request.ReservedResources);
        ArgumentNullException.ThrowIfNull(request.ReplicaDemand);
        ArgumentNullException.ThrowIfNull(request.ForegroundBudget);
        return this.SubmitAsync(PlacementEdit.From(request), cancellationToken);
    }

    internal Task<CommandResult> UpdateBudgetAsync(EnrollNodeRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request.Capacity);
        ArgumentNullException.ThrowIfNull(request.ReservedResources);
        ArgumentNullException.ThrowIfNull(request.ReplicaDemand);
        ArgumentNullException.ThrowIfNull(request.ForegroundBudget);
        return this.SubmitAsync(PlacementEdit.From(request) with { UpdateBudget = true }, cancellationToken);
    }

    internal Task<CommandResult> SubmitRebalanceAsync(RebalanceRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return this.SubmitAsync(new RebalanceCommand(request), cancellationToken);
    }
}
