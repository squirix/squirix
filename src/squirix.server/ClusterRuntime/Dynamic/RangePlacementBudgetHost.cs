using System;
using System.Text.Json.Serialization;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Reserve external and in-flight work once. Per-replica demand includes promotion to leader during recovery.</summary>
/// <param name="NodeId">Node identifier.</param>
/// <param name="Incarnation">Node incarnation.</param>
/// <param name="Host">Physical host identifier.</param>
/// <param name="Domain">Failure domain.</param>
/// <param name="Eligible">Whether placement may use the host.</param>
/// <param name="ReplicaLimit">Replica count limit.</param>
/// <param name="LeaderLimit">Leader count limit.</param>
/// <param name="Capacity">Host resource envelope.</param>
/// <param name="Reserved">Resources already reserved.</param>
/// <param name="PerReplica">Projected demand for one replica.</param>
/// <param name="EnrolledAt">Enrollment revision.</param>
internal sealed record RangePlacementBudgetHost(
    string NodeId,
    Guid Incarnation,
    string Host,
    string Domain,
    bool Eligible,
    int ReplicaLimit,
    int LeaderLimit,
    RangePlacementResources Capacity,
    RangePlacementResources Reserved,
    RangePlacementResources PerReplica,
    ulong EnrolledAt = 0)
{
    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    internal RangeForegroundBudget? Foreground { get; init; }

    [JsonInclude]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    internal ulong UpdatedAt { get; init; }

    internal bool SameIdentity(RangePlacementBudgetHost prior) =>
        Incarnation == prior.Incarnation && Eligible == prior.Eligible && string.Equals(NodeId, prior.NodeId, StringComparison.Ordinal) &&
        string.Equals(Host, prior.Host, StringComparison.Ordinal) && string.Equals(Domain, prior.Domain, StringComparison.Ordinal);

    internal bool Fits(int count, int retained = 0, int copies = 0, bool admission = false) => count <= ReplicaLimit &&
                                                                                               FitsBytes(
                                                                                                   Capacity.Memory,
                                                                                                   Reserved.Memory,
                                                                                                   PerReplica.Memory,
                                                                                                   (Int128)count + retained + copies,
                                                                                                   admission) &&
                                                                                               FitsBytes(
                                                                                                   Capacity.Disk,
                                                                                                   Reserved.Disk,
                                                                                                   PerReplica.Disk,
                                                                                                   (Int128)count + retained + copies,
                                                                                                   admission) &&
                                                                                               FitsRate(Capacity.Cpu, Reserved.Cpu, PerReplica.Cpu, count, copies) &&
                                                                                               FitsRate(Capacity.Network, Reserved.Network, PerReplica.Network, count, copies) &&
                                                                                               FitsRate(Capacity.Flush, Reserved.Flush, PerReplica.Flush, count, copies);

    /// <summary>
    /// At most one outbound snapshot (compaction or repair) and one inbound rebuild may coexist.
    /// Their peak must fit even when two replica envelopes exceed the usual 20% reserve.
    /// </summary>
    /// <param name="capacity">The configured resource limit.</param>
    /// <param name="reserved">The amount already reserved.</param>
    /// <param name="unit">The size of each allocation.</param>
    /// <param name="copies">The number of copies to account for.</param>
    /// <param name="admission">The admission requirement.</param>
    /// <returns>Whether all copies fit in the available space.</returns>
    private static bool FitsBytes(long capacity, long reserved, long unit, Int128 copies, bool admission)
    {
        var used = reserved + (copies * unit);
        return used * 5 < (Int128)capacity * 4 && (!admission || used + ((Int128)2 * unit) <= capacity);
    }

    private static bool FitsRate(long capacity, long reserved, long unit, int replicas, int copies) =>
        reserved + (((Int128)replicas + copies) * unit) <= capacity && (Int128)copies * unit * 10 <= capacity;
}
