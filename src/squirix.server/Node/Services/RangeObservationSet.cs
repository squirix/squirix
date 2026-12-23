using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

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
        if (!CollectAssignments(state, expected))
            return false;

        var routes = new Dictionary<Guid, RangeRoute>();
        foreach (var route in ranges.Routes)
            routes.Add(route.Id, route);

        // The storage sweep cannot attribute a partial parent to either copy. Both groups
        // stay unknown, including their other ranges, until the overlay is removed.
        var excluded = new HashSet<Guid>();
        var targets = new Dictionary<Guid, (Guid Target, ulong Through)>();
        if (!CollectOverlays(state, routes, targets, excluded))
            return false;

        var leaders = new Dictionary<Guid, (string Node, ulong Term)>();
        var firstEnd = long.MaxValue;
        var lastStart = long.MinValue;
        var now = clock.GetTimestamp();
        foreach (var sample in samples)
        {
            var window = sample.Demand;
            if (Assignments(state, sample, clock, now, expected) is not { } assigned)
                return false;

            firstEnd = Math.Min(firstEnd, window.Ended);
            lastStart = Math.Max(lastStart, window.Started);
            var reporting = new HashSet<Guid>();
            if (!ValidResources(state, sample, assigned, reporting, leaders) ||
                !ValidRows(sample, reporting, routes, targets) ||
                !ValidStorage(state, sample, clock, now, reporting, routes, excluded))
                return false;
        }

        return expected.Count == 0 && lastStart < firstEnd;
    }

    internal static bool ValidDemand(RangeDemand row, in RangeRoute route)
    {
        if ((Int128)row.Reads + row.Writes + row.Refusals + row.Failures + row.Ambiguous > int.MaxValue ||
            (Int128)row.LocalGrantExhaustions + row.CapacityExhaustions > row.Refusals ||
            row.Histogram.Length != (row.Completed > 0 ? 256 : 0))
            return false;

        Int128 events = 0;
        foreach (var count in row.Histogram)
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

        return events == row.Completed && ValidBins(row, in route);
    }

    private static bool ValidBins(RangeDemand row, in RangeRoute route)
    {
        UInt128 cursor = route.Start;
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

    private static bool CollectAssignments(CatalogCheckpoint state, Dictionary<string, HashSet<Guid>> expected)
    {
        foreach (var host in state.Ranges!.Metadata.Budget!.Hosts)
        {
            if (state.Membership?.FindNode(host.NodeId)?.Incarnation != host.Incarnation ||
                !expected.TryAdd(host.NodeId, []))
                return false;
        }

        foreach (var placement in state.Groups!.Placements)
        {
            if (RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId))
                continue;
            foreach (var voter in placement.EffectiveVoters)
            {
                if (!expected.TryGetValue(voter, out var ids) || !ids.Add(placement.Plan.GroupId))
                    return false;
            }
        }

        return true;
    }

    private static bool CollectOverlays(
        CatalogCheckpoint state,
        Dictionary<Guid, RangeRoute> routes,
        Dictionary<Guid, (Guid Target, ulong Through)> targets,
        HashSet<Guid> excluded)
    {
        foreach (var overlay in state.Ranges!.Metadata.Overlays)
        {
            if (!routes.TryGetValue(overlay.Parent, out var parent) || parent.Owner != overlay.Source ||
                parent.Epoch != overlay.Epoch ||
                (targets.TryGetValue(overlay.Parent, out var previous) && previous.Target != overlay.Target))
                return false;
            targets[overlay.Parent] = (overlay.Target, RangePartitioner.Hash(overlay.Key));
            _ = excluded.Add(overlay.Source);
            _ = excluded.Add(overlay.Target);
        }

        return true;
    }

    private static HashSet<Guid>? Assignments(
        CatalogCheckpoint state,
        RangeObservation sample,
        TimeProvider clock,
        long now,
        Dictionary<string, HashSet<Guid>> expected)
    {
        var ranges = state.Ranges!;
        var window = sample.Demand;
        return sample.Cluster == state.ClusterId && sample.Revision == state.Revision && sample.MapRevision == ranges.Revision &&
            expected.Remove(sample.Node, out var assigned) && sample.Resources.Complete && window.Complete &&
            window.Policy == RangeSamplingPolicy.From(ranges.Metadata.Policy) && window.Sequence > 0 &&
            window.Ended <= now && window.Started < window.Ended && clock.GetElapsedTime(window.Ended, now) <= RangeSamplingPolicy.MaximumAge
                ? assigned
                : null;
    }

    private static bool ValidResources(
        CatalogCheckpoint state,
        RangeObservation sample,
        HashSet<Guid> assigned,
        HashSet<Guid> reporting,
        Dictionary<Guid, (string Node, ulong Term)> leaders)
    {
        Int128 network = sample.Resources.CatalogNetworkBytes;
        Int128 disk = sample.Resources.CatalogDiskBytes;
        Int128 transfer = 0;
        var peak = sample.Resources.CatalogFlushTicks;
        foreach (var group in sample.Resources.Groups)
        {
            if (!group.Complete || group.Term == 0 || string.IsNullOrEmpty(group.LeaderId) ||
                !reporting.Add(group.GroupId) || !assigned.Contains(group.GroupId) || group.TransferBytes > group.NetworkBytes ||
                state.Groups!.FindPlacement(group.GroupId) is not { } placement ||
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

        return reporting.Count == assigned.Count && network == sample.Resources.NetworkBytes &&
            disk == sample.Resources.DiskBytes && transfer == sample.Resources.TransferBytes && peak == sample.Resources.FlushTicks;
    }

    private static bool ValidRows(
        RangeObservation sample,
        HashSet<Guid> reporting,
        Dictionary<Guid, RangeRoute> routes,
        Dictionary<Guid, (Guid Target, ulong Through)> targets)
    {
        var demand = new HashSet<(Guid Group, Guid Range)>();
        foreach (var row in sample.Demand.Rows)
        {
            if (!reporting.Contains(row.Group) || !demand.Add((row.Group, row.Range)) ||
                !routes.TryGetValue(row.Range, out var route) || !ValidDemand(row, in route))
                return false;

            // The data path has already verified the full tuple. A hash can straddle the cursor.
            if (route.Owner != row.Group &&
                (!targets.TryGetValue(row.Range, out var prefix) || prefix.Target != row.Group ||
                    (row.Keys.Length > 0 && row.Keys[^1].Hash > prefix.Through) ||
                    (row.Bins.Length > 0 && row.Bins[^1].Last > prefix.Through)))
                return false;
        }

        return true;
    }

    private static bool ValidStorage(
        CatalogCheckpoint state,
        RangeObservation sample,
        TimeProvider clock,
        long now,
        HashSet<Guid> reporting,
        Dictionary<Guid, RangeRoute> routes,
        HashSet<Guid> excluded)
    {
        if (sample.Storage == null)
            return true;

        var covered = new HashSet<Guid>();
        foreach (var item in sample.Storage)
        {
            if (excluded.Contains(item.Group) || !reporting.Contains(item.Group) || !covered.Add(item.Range) ||
                !routes.TryGetValue(item.Range, out var route) || route.Owner != item.Group ||
                item.Started > now || clock.GetElapsedTime(item.Started, now) > RangeSamplingPolicy.MaximumAge)
                return false;
        }

        foreach (var route in state.Ranges!.Routes)
        {
            if (reporting.Contains(route.Owner) && !excluded.Contains(route.Owner) && !covered.Contains(route.Id))
                return false;
        }

        return true;
    }
}
