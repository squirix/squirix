using System;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Local observation only. A window never establishes ownership or authorizes a client operation.</summary>
/// <param name="Node">Reporting host.</param>
/// <param name="Cluster">Cluster identity.</param>
/// <param name="Revision">Catalog revision.</param>
/// <param name="MapRevision">Routing map revision.</param>
/// <param name="Demand">Observed client demand.</param>
/// <param name="Resources">Local resource measurements.</param>
internal sealed record RangeObservation(string Node, Guid Cluster, ulong Revision, ulong MapRevision, RangeDemandWindow Demand, RangeHostResources Resources)
{
    internal RangeStorageEstimate[]? Storage { get; init; }

    internal RangeConfidence Confidence(CatalogCheckpoint? current, Guid group, Guid range, TimeProvider clock, in GroupLeaderView live)
    {
        if (!live.Served || !live.HasAuthority || live.LedWithoutAuthority || live.HighestObservedTerm > live.Term || current?.Ranges is not { } ranges ||
            current.ClusterId != Cluster || current.Revision != Revision || ranges.Revision != MapRevision || Demand.Policy != RangeSamplingPolicy.From(ranges.Metadata.Policy) ||
            !Resources.Complete || Resources.WindowTicks < RangeSamplingPolicy.Duration.Ticks || Resources.WindowTicks >= RangeSamplingPolicy.MaximumAge.Ticks ||
            RangeDecisionLedger.Uses(current, group))
            return RangeConfidence.Missing;

        foreach (var route in ranges.Routes)
        {
            if (route.Id != range || route.Owner != group)
                continue;
            foreach (var replica in Resources.Groups)
            {
                if (replica.GroupId != group || !replica.Complete || replica.Term == 0 || replica.Term != live.Term ||
                    !string.Equals(replica.LeaderId, Node, StringComparison.Ordinal))
                    continue;

                return Demand.Confidence(FindCounter(group, range), clock, clock.GetTimestamp());
            }
        }

        return RangeConfidence.Missing;
    }

    internal bool TryStorage(Guid group, Guid? range, TimeProvider clock, out RangeStorageEstimate estimate)
    {
        estimate = default;
        if (Storage == null || !Resources.Complete)
            return false;

        var now = clock.GetTimestamp();
        var found = false;
        foreach (var item in Storage)
        {
            if (item.Group != group || (range is not null && item.Range != range))
                continue;
            if (item.Started > now || clock.GetElapsedTime(item.Started, now) > RangeSamplingPolicy.MaximumAge)
                return false;

            estimate = new RangeStorageEstimate(
                group,
                range ?? Guid.Empty,
                estimate.Entries + item.Entries,
                estimate.ResidentBytes + item.ResidentBytes,
                estimate.BackedBytes + item.BackedBytes)
            {
                MembershipChanges = Math.Max(estimate.MembershipChanges, item.MembershipChanges),
                Started = found ? Math.Min(item.Started, estimate.Started) : item.Started,
            };
            found = true;
        }

        return found && (estimate.Entries != 0 || estimate.StableMembership);
    }

    private RangeDemand? FindCounter(Guid group, Guid range)
    {
        foreach (var row in Demand.Rows)
        {
            if (row.Group == group && row.Range == range)
                return row;
        }

        return null;
    }
}
