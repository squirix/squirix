using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PlacementHost
{
    internal PlacementHost(CatalogCheckpoint state, string nodeId)
    {
        if (state.Membership?.FindAdmission(nodeId) is not { } admission || state.Ranges?.Metadata.Budget is not { } budget)
            throw new InvalidOperationException("Placement requires an active member and a configured placement budget.");

        ClusterId = state.ClusterId;
        CatalogRevision = state.Revision;
        NodeId = nodeId;
        Incarnation = admission.Node.Incarnation;
        AdmissionId = admission.OperationId == Guid.Empty ? null : admission.OperationId;
        var current = Find(budget, nodeId);
        Budget = current == null ? null : new PlacementHostBudget(current);
        HostId = current?.Host ?? string.Empty;
        FailureDomain = current?.Domain ?? string.Empty;
        MaxReplicas = current?.ReplicaLimit ?? 0;
        MaxPreferredLeaders = current?.LeaderLimit ?? 0;
        Capacity = new ResourceBudget(current?.Capacity ?? default);
        ReservedResources = new ResourceBudget(current?.Reserved ?? default);
        ReplicaDemand = new ResourceBudget(current?.PerReplica ?? default);
        DiskWriteBytesPerSecond = current?.Foreground?.DiskBytesPerSecond ?? 0;
        ReservedDiskWriteBytesPerSecond = current?.Foreground?.ReservedDiskBytesPerSecond ?? 0;
        BaselineP99LatencyTicks = current?.Foreground?.ControlP99Ticks ?? 0;
        BaselineRequestsPerSecond = current?.Foreground?.ControlRequestsPerSecond ?? 0;
    }

    internal static ulong? ConfirmedRevision(CatalogCheckpoint applied, RangeCatalogCommand update) =>
        update.Host is { } desired && applied.Ranges?.Metadata.Budget is { } budget && Find(budget, desired.NodeId) is { } recorded &&
        recorded.EnrolledAt > update.ExpectedRevision && recorded == desired with { EnrolledAt = recorded.EnrolledAt }
            ? recorded.EnrolledAt
            : null;

    internal static RangePlacementBudgetHost? Find(RangePlacementBudget budget, string nodeId)
    {
        foreach (var host in budget.Hosts)
        {
            if (string.Equals(host.NodeId, nodeId, StringComparison.Ordinal))
                return host;
        }

        return null;
    }
}
