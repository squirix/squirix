using System;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed record PlacementEdit(
    Guid ClusterId,
    ulong Revision,
    RangeCatalogPolicy? Policy = null,
    ulong PolicyRevision = 0,
    bool? Paused = null,
    Guid AdmissionId = default,
    RangePlacementBudgetHost? Host = null) : ICatalogEdit
{
    internal bool UpdateBudget { get; init; }

    CommandResult? ICatalogEdit.Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        var code = Prepare(state, out var update);
        command = code == CommandCode.Applied ? GroupCommands.Range(state, update!) : null;
        return command == null ? new CommandResult(code, state.ClusterId, state.Revision) : null;
    }

    internal static PlacementEdit From(PlacementRevision request, bool paused) =>
        new(request.ClusterId, request.ExpectedCatalogRevision, PolicyRevision: request.ExpectedPolicyRevision, Paused: paused);

    internal static PlacementEdit From(SetPlacementPolicyRequest request)
    {
        var policy = new RangeCatalogPolicy(
            1,
            request.ExpectedPolicyRevision,
            request.IsObserveOnly,
            request.IsPaused,
            request.LowThresholdBasisPoints,
            request.HighThresholdBasisPoints,
            request.MaxConcurrentTransfers)
        {
            Execution = new RangePlacementExecution(
                request.AllowsLeaderTransfers,
                request.AllowsReplicaMoves,
                request.AllowsRangeTransfers,
                request.AllowsRangeSplits,
                request.AllowsRangeMerges),
        };
        return new PlacementEdit(request.ClusterId, request.ExpectedCatalogRevision, policy);
    }

    internal static PlacementEdit From(EnrollNodeRequest request)
    {
        var rates = request.ForegroundBudget;
        var host = new RangePlacementBudgetHost(
            request.NodeId,
            request.Incarnation,
            request.HostId,
            request.FailureDomain,
            true,
            request.MaxReplicas,
            request.MaxPreferredLeaders,
            request.Capacity.Snapshot(),
            request.ReservedResources.Snapshot(),
            request.ReplicaDemand.Snapshot())
        {
            Foreground = new RangeForegroundBudget(
                rates.DiskWriteBytesPerSecond,
                rates.ReservedDiskWriteBytesPerSecond,
                rates.BaselineP99LatencyTicks,
                rates.BaselineRequestsPerSecond),
        };
        return new PlacementEdit(request.ClusterId, request.ExpectedCatalogRevision, AdmissionId: request.AdmissionId, Host: host);
    }

    internal CommandCode Prepare(CatalogCheckpoint state, out RangeCatalogCommand? update)
    {
        update = null;
        if (state.ClusterId != ClusterId)
            return CommandCode.ClusterIdMismatch;
        if (state.Revision != Revision)
            return CommandCode.RevisionChanged;
        if (state.Ranges is not { Revision: > 0 } ranges)
            return CommandCode.CatalogNotReady;
        if (Host != null)
            return UpdateBudget ? Revise(state, Host, out update) : Enroll(state, Host, out update);

        var current = ranges.Metadata.Policy;
        if ((Policy?.Revision ?? PolicyRevision) != current.Revision)
            return CommandCode.PolicyRevisionChanged;

        var desired = Policy ?? current with { Paused = Paused!.Value };
        if (!desired.ValidSettings)
            return CommandCode.InvalidPolicy;

        update = new RangeCatalogCommand(RangeCatalogAction.Policy, Revision, Policy: desired);
        return current == desired ? CommandCode.Unchanged : CommandCode.Applied;
    }

    private CommandCode Revise(CatalogCheckpoint state, RangePlacementBudgetHost host, out RangeCatalogCommand? update)
    {
        update = null;
        if (string.IsNullOrWhiteSpace(host.NodeId) || state.Membership?.FindAdmission(host.NodeId) is not { } admission ||
            admission.Node.Incarnation != host.Incarnation || admission.OperationId != AdmissionId)
            return CommandCode.InvalidAdmission;
        if (state.Ranges?.Metadata.Budget is not { } budget || Revision == ulong.MaxValue || NodeLimits.Find(budget, host.NodeId) is not { } old)
            return CommandCode.InvalidBudget;

        if (old.Foreground == null && host.Foreground == new RangeForegroundBudget(0, 0, 0, 0))
            host = host with { Foreground = null };
        if (budget.Update(state, host, Revision + 1) is not { } next)
            return CommandCode.InvalidBudget;
        if (ReferenceEquals(next, budget))
            return CommandCode.Unchanged;

        update = new RangeCatalogCommand(RangeCatalogAction.UpdateBudget, Revision, Host: host);
        return CommandCode.Applied;
    }

    private CommandCode Enroll(CatalogCheckpoint state, RangePlacementBudgetHost host, out RangeCatalogCommand? update)
    {
        update = null;
        if (AdmissionId == Guid.Empty || string.IsNullOrWhiteSpace(host.NodeId) || state.Membership?.FindAdmission(host.NodeId) is not { } admission ||
            admission.Node.Incarnation != host.Incarnation || admission.OperationId != AdmissionId)
            return CommandCode.InvalidAdmission;
        if (state.Ranges?.Metadata.Budget is not { } budget || Revision == ulong.MaxValue)
            return CommandCode.InvalidBudget;
        if (NodeLimits.Find(budget, host.NodeId) != null)
            return CommandCode.AlreadyEnrolled;
        if (budget.Enroll(state, host, Revision + 1) == null)
            return CommandCode.InvalidBudget;

        update = new RangeCatalogCommand(RangeCatalogAction.EnrollHost, Revision, Host: host);
        return CommandCode.Applied;
    }
}
