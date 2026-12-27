using System;
using Squirix.Server.Cluster.Dynamic;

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
    ClusterCommandResult? ICatalogEdit.Prepare(CatalogCheckpoint state, out CatalogLogCommand? command)
    {
        var code = Prepare(state, out var update);
        command = code == ClusterCommandCode.Applied ? GroupCommands.Range(state, update!) : null;
        return command == null ? new ClusterCommandResult(code, state.ClusterId, state.Revision) : null;
    }

    internal static PlacementEdit From(ApplyPlacementRequest request)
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

    internal static PlacementEdit From(EnrollPlacementHostRequest request)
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

    internal ClusterCommandCode Prepare(CatalogCheckpoint state, out RangeCatalogCommand? update)
    {
        update = null;
        if (state.ClusterId != ClusterId)
            return ClusterCommandCode.ClusterIdMismatch;
        if (state.Revision != Revision)
            return ClusterCommandCode.RevisionChanged;
        if (state.Ranges is not { Revision: > 0 } ranges)
            return ClusterCommandCode.CatalogNotReady;
        if (Host != null)
            return Enroll(state, Host, out update);

        var current = ranges.Metadata.Policy;
        if ((Policy?.Revision ?? PolicyRevision) != current.Revision)
            return ClusterCommandCode.PolicyRevisionChanged;

        var desired = Policy ?? current with { Paused = Paused!.Value };
        if (!desired.ValidSettings)
            return ClusterCommandCode.InvalidPolicy;

        update = new RangeCatalogCommand(RangeCatalogAction.Policy, Revision, Policy: desired);
        return current == desired ? ClusterCommandCode.Unchanged : ClusterCommandCode.Applied;
    }

    private ClusterCommandCode Enroll(CatalogCheckpoint state, RangePlacementBudgetHost host, out RangeCatalogCommand? update)
    {
        update = null;
        if (AdmissionId == Guid.Empty || string.IsNullOrWhiteSpace(host.NodeId) || state.Membership?.FindAdmission(host.NodeId) is not { } admission ||
            admission.Node.Incarnation != host.Incarnation || admission.OperationId != AdmissionId)
            return ClusterCommandCode.InvalidAdmission;
        if (state.Ranges?.Metadata.Budget is not { } budget || Revision == ulong.MaxValue)
            return ClusterCommandCode.InvalidBudget;
        if (PlacementHost.Find(budget, host.NodeId) != null)
            return ClusterCommandCode.AlreadyEnrolled;
        if (budget.Enroll(state, host, Revision + 1) == null)
            return ClusterCommandCode.InvalidBudget;

        update = new RangeCatalogCommand(RangeCatalogAction.EnrollHost, Revision, Host: host);
        return ClusterCommandCode.Applied;
    }
}
