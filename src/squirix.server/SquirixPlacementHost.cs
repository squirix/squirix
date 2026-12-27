using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server;

/// <summary>A detached enrollment for one admitted node. Fill the declared limits and measured rates before submitting. Do not edit concurrently.</summary>
public sealed class SquirixPlacementHost
{
    internal SquirixPlacementHost(CatalogCheckpoint state, string nodeId)
    {
        if (state.Membership?.FindAdmission(nodeId) is not { } admission || admission.OperationId == Guid.Empty || state.Ranges?.Metadata.Budget is not { } budget)
            throw new InvalidOperationException("Enrollment requires a joined node and a configured placement budget.");

        ClusterId = state.ClusterId;
        CatalogRevision = state.Revision;
        NodeId = nodeId;
        Incarnation = admission.Node.Incarnation;
        AdmissionId = admission.OperationId;
        var current = Find(budget, nodeId);
        Enrolled = current != null;
        Host = current?.Host ?? string.Empty;
        Domain = current?.Domain ?? string.Empty;
        ReplicaLimit = current?.ReplicaLimit ?? 0;
        LeaderLimit = current?.LeaderLimit ?? 0;
        Capacity = new SquirixPlacementResources(current?.Capacity ?? default);
        Reserved = new SquirixPlacementResources(current?.Reserved ?? default);
        PerReplica = new SquirixPlacementResources(current?.PerReplica ?? default);
        DiskBytesPerSecond = current?.Foreground?.DiskBytesPerSecond ?? 0;
        ReservedDiskBytesPerSecond = current?.Foreground?.ReservedDiskBytesPerSecond ?? 0;
        ControlP99Ticks = current?.Foreground?.ControlP99Ticks ?? 0;
        ControlRequestsPerSecond = current?.Foreground?.ControlRequestsPerSecond ?? 0;
    }

    /// <summary>Gets the committed join operation identifier.</summary>
    public Guid AdmissionId { get; }

    /// <summary>Gets the sustainable host envelope to inspect or fill.</summary>
    public SquirixPlacementResources Capacity { get; }

    /// <summary>Gets the exact catalog revision for this edit.</summary>
    public ulong CatalogRevision { get; }

    /// <summary>Gets the catalog cluster identifier.</summary>
    public Guid ClusterId { get; }

    /// <summary>Gets or sets the measured foreground p99 latency at equal offered load in 100 ns ticks.</summary>
    public long ControlP99Ticks { get; set; }

    /// <summary>Gets or sets the measured foreground throughput at equal offered load in requests per second.</summary>
    public long ControlRequestsPerSecond { get; set; }

    /// <summary>Gets or sets the sustainable disk write rate in bytes per second.</summary>
    public long DiskBytesPerSecond { get; set; }

    /// <summary>Gets or sets the failure domain shared by correlated hosts.</summary>
    public string Domain { get; set; }

    /// <summary>Gets a value indicating whether the catalog already assigns this host a budget.</summary>
    public bool Enrolled { get; }

    /// <summary>Gets or sets the unique physical host identifier.</summary>
    public string Host { get; set; }

    /// <summary>Gets the admitted disk incarnation.</summary>
    public Guid Incarnation { get; }

    /// <summary>Gets or sets the planned leadership limit, from 1 to 32 and at most the replica limit.</summary>
    public int LeaderLimit { get; set; }

    /// <summary>Gets the authenticated node identifier.</summary>
    public string NodeId { get; }

    /// <summary>Gets the per-replica demand including promotion and recovery.</summary>
    public SquirixPlacementResources PerReplica { get; }

    /// <summary>Gets or sets the maximum hosted data groups, from 1 to 64.</summary>
    public int ReplicaLimit { get; set; }

    /// <summary>Gets the resources reserved for other work.</summary>
    public SquirixPlacementResources Reserved { get; }

    /// <summary>Gets or sets the disk write rate reserved for other work in bytes per second.</summary>
    public long ReservedDiskBytesPerSecond { get; set; }

    internal static bool Confirmed(CatalogCheckpoint applied, RangeCatalogCommand update) => update.Host is { } desired && applied.Ranges?.Metadata.Budget is { } budget &&
                                                                                             Find(budget, desired.NodeId) is { } recorded &&
                                                                                             recorded.EnrolledAt > update.ExpectedRevision &&
                                                                                             recorded == desired with { EnrolledAt = recorded.EnrolledAt };

    internal RangeCatalogCommand? Update(CatalogCheckpoint current)
    {
        if (Enrolled || current.ClusterId != ClusterId || current.Revision != CatalogRevision || CatalogRevision == ulong.MaxValue ||
            current.Membership?.FindAdmission(NodeId) is not { } admission || admission.Node.Incarnation != Incarnation || admission.OperationId != AdmissionId ||
            current.Ranges is not { Revision: > 0, Metadata.Budget: { } budget } || Find(budget, NodeId) != null)
            return null;

        var host = new RangePlacementBudgetHost(NodeId, Incarnation, Host, Domain, true, ReplicaLimit, LeaderLimit, Capacity.Snapshot(), Reserved.Snapshot(), PerReplica.Snapshot())
        {
            Foreground = new RangeForegroundBudget(DiskBytesPerSecond, ReservedDiskBytesPerSecond, ControlP99Ticks, ControlRequestsPerSecond),
        };
        return budget.Enroll(current, host, CatalogRevision + 1) != null ? new RangeCatalogCommand(RangeCatalogAction.EnrollHost, CatalogRevision, Host: host) : null;
    }

    private static RangePlacementBudgetHost? Find(RangePlacementBudget budget, string nodeId)
    {
        foreach (var host in budget.Hosts)
        {
            if (string.Equals(host.NodeId, nodeId, StringComparison.Ordinal))
                return host;
        }

        return null;
    }
}
