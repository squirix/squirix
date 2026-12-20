using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Validate a complete cut before exposing any placement inputs to the planner.</summary>
internal static class RangeObservationSet
{
    internal static bool Valid(CatalogCheckpoint state, RangeObservation[] samples, TimeProvider clock)
    {
        if (state.Ranges is not { Metadata.Budget: { } budget } ranges || state.Groups == null ||
            samples.Length != budget.Hosts.Length || samples.Length == 0 || ranges.Routes.IsDefaultOrEmpty ||
            ranges.Routes.Length > RangeSamplingPolicy.MaximumCardinality)
            return false;

        var expected = new Dictionary<string, HashSet<Guid>>(StringComparer.Ordinal);
        foreach (var host in budget.Hosts)
        {
            if (state.Membership?.FindNode(host.NodeId)?.Incarnation != host.Incarnation ||
                !expected.TryAdd(host.NodeId, []))
                return false;
        }

        foreach (var placement in state.Groups.Placements)
        {
            if (RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId))
                continue;
            foreach (var voter in placement.EffectiveVoters)
            {
                if (!expected.TryGetValue(voter, out var ids) || !ids.Add(placement.Plan.GroupId))
                    return false;
            }
        }

        var routes = new Dictionary<Guid, RangeRoute>();
        foreach (var route in ranges.Routes)
            routes.Add(route.Id, route);
        // The storage sweep cannot attribute a partial parent to either copy. Both groups
        // stay unknown, including their other ranges, until the overlay is removed.
        var excluded = new HashSet<Guid>();
        var targets = new Dictionary<Guid, (Guid Target, ulong Through)>();
        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (!routes.TryGetValue(overlay.Parent, out var parent) || parent.Owner != overlay.Source ||
                parent.Epoch != overlay.Epoch ||
                (targets.TryGetValue(overlay.Parent, out var previous) && previous.Target != overlay.Target))
                return false;
            targets[overlay.Parent] = (overlay.Target, RangePartitioner.Hash(overlay.Key));
            _ = excluded.Add(overlay.Source);
            _ = excluded.Add(overlay.Target);
        }
        var leaders = new Dictionary<Guid, (string Node, ulong Term)>();
        var firstEnd = long.MaxValue;
        var lastStart = long.MinValue;
        long now = clock.GetTimestamp();
        foreach (var sample in samples)
        {
            var window = sample.Demand;
            if (sample.Cluster != state.ClusterId || sample.Revision != state.Revision || sample.MapRevision != ranges.Revision ||
                !expected.Remove(sample.Node, out var assigned) || !sample.Resources.Complete || !window.Complete ||
                window.Policy != RangeSamplingPolicy.From(ranges.Metadata.Policy) || window.Sequence <= 0 ||
                window.Ended > now || window.Started >= window.Ended || clock.GetElapsedTime(window.Ended, now) > RangeSamplingPolicy.MaximumAge)
                return false;

            firstEnd = Math.Min(firstEnd, window.Ended);
            lastStart = Math.Max(lastStart, window.Started);
            var reporting = new HashSet<Guid>();
            Int128 network = sample.Resources.CatalogNetworkBytes;
            Int128 disk = sample.Resources.CatalogDiskBytes;
            Int128 transfer = 0;
            long peak = sample.Resources.CatalogFlushTicks;
            foreach (var group in sample.Resources.Groups)
            {
                if (!group.Complete || group.Term == 0 || string.IsNullOrEmpty(group.LeaderId) ||
                    !reporting.Add(group.GroupId) || !assigned.Contains(group.GroupId) || group.TransferBytes > group.NetworkBytes ||
                    state.Groups.FindPlacement(group.GroupId) is not { } placement ||
                    !placement.EffectiveVoters.AsSpan().Contains(group.LeaderId))
                    return false;
                var identity = (group.LeaderId, group.Term);
                if (!leaders.TryAdd(group.GroupId, identity) && leaders[group.GroupId] != identity)
                    return false;
                network += group.NetworkBytes;
                disk += group.DiskBytes;
                transfer += group.TransferBytes;
                peak = Math.Max(peak, group.FlushTicks);
            }
            if (reporting.Count != assigned.Count || network != sample.Resources.NetworkBytes ||
                disk != sample.Resources.DiskBytes || transfer != sample.Resources.TransferBytes || peak != sample.Resources.FlushTicks)
                return false;

            var demand = new HashSet<(Guid Group, Guid Range)>();
            foreach (var row in window.Rows)
            {
                if (!reporting.Contains(row.Group) || !demand.Add((row.Group, row.Range)) ||
                    !routes.TryGetValue(row.Range, out var route) || !ValidDemand(row, route))
                    return false;
                // The data path has already verified the full tuple. A hash can straddle the cursor.
                if (route.Owner != row.Group)
                {
                    if (!targets.TryGetValue(row.Range, out var prefix) || prefix.Target != row.Group ||
                        (row.Keys.Length > 0 && row.Keys[^1].Hash > prefix.Through) ||
                        (row.Bins.Length > 0 && row.Bins[^1].Last > prefix.Through))
                        return false;
                }
            }
            if (sample.Storage == null)
                continue;

            var covered = new HashSet<Guid>();
            foreach (var item in sample.Storage)
            {
                if (excluded.Contains(item.Group) || !reporting.Contains(item.Group) || !covered.Add(item.Range) ||
                    !routes.TryGetValue(item.Range, out var route) || route.Owner != item.Group ||
                    item.Started > now || clock.GetElapsedTime(item.Started, now) > RangeSamplingPolicy.MaximumAge)
                    return false;
            }
            foreach (var route in ranges.Routes)
            {
                if (reporting.Contains(route.Owner) && !excluded.Contains(route.Owner) && !covered.Contains(route.Id))
                    return false;
            }
        }

        return expected.Count == 0 && lastStart < firstEnd;
    }

    internal static bool ValidDemand(RangeDemand row, RangeRoute route)
    {
        if ((Int128)row.Reads + row.Writes + row.Refusals + row.Failures + row.Ambiguous > int.MaxValue ||
            (Int128)row.LocalGrantExhaustions + row.CapacityExhaustions > row.Refusals ||
            row.Histogram.Length != (row.Completed > 0 ? 256 : 0))
            return false;

        Int128 events = 0;
        foreach (long count in row.Histogram)
            events += count;
        if (events != row.Completed)
            return false;

        events = 0;
        UInt128 cursor = route.Start;
        foreach (var key in row.Keys)
        {
            if (key.Hash < cursor || key.Hash >= route.End || key.Count <= key.Error)
                return false;
            events += key.Count;
            cursor = (UInt128)key.Hash + 1;
        }
        if (events != row.Completed)
            return false;

        cursor = route.Start;
        Int128 reads = 0;
        Int128 writes = 0;
        Int128 bytes = 0;
        foreach (var bin in row.Bins)
        {
            if (bin.Hash < cursor || bin.Last < bin.Hash || bin.Last >= route.End || bin.PeakBytes > bin.Bytes ||
                (bin.Reads == 0 && bin.Writes == 0))
                return false;
            cursor = (UInt128)bin.Last + 1;
            reads += bin.Reads;
            writes += bin.Writes;
            bytes += bin.Bytes;
        }
        return reads == row.Reads && writes == row.Writes && bytes <= row.ClientBytes;
    }
}
