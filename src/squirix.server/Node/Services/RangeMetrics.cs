using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Exports the last sealed leader window without walking the cache or advancing the sampler.</summary>
internal static class RangeMetrics
{
    internal static void Append(StringBuilder output, RangeObservation? sample, CatalogCheckpoint? current, TimeProvider clock)
    {
        if (sample is not { Demand.Complete: true } || current?.Ranges is not { } map || current.ClusterId != sample.Cluster ||
            sample.Revision != current.Revision || map.Revision != sample.MapRevision || sample.Demand.Policy != RangeSamplingPolicy.From(map.Metadata.Policy) ||
            sample.Demand.Confidence(null, clock, clock.GetTimestamp()) != RangeConfidence.Idle)
            return;

        var seconds = clock.GetElapsedTime(sample.Demand.Started, sample.Demand.Ended).TotalSeconds;
        if (seconds < RangeSamplingPolicy.Duration.TotalSeconds || seconds >= RangeSamplingPolicy.MaximumAge.TotalSeconds)
            return;

        AppendRoutes(output, sample, map, seconds, clock);
    }

    private static void AppendRoutes(StringBuilder output, RangeObservation sample, RangeCatalogState map, double seconds, TimeProvider clock)
    {
        var leaders = new Dictionary<Guid, ulong>();
        foreach (var group in sample.Resources.Groups)
        {
            // A term change can leave a known leader without a continuous measurement window.
            if (group.Complete && group.Term > 0 && string.Equals(group.LeaderId, sample.Node, StringComparison.Ordinal))
                leaders[group.GroupId] = group.Term;
        }

        var demand = new Dictionary<(Guid, Guid), RangeDemand>();
        foreach (var row in sample.Demand.Rows)
            demand[(row.Group, row.Range)] = row;

        var sizes = new Dictionary<(Guid, Guid), RangeStorageEstimate>();
        var now = clock.GetTimestamp();
        foreach (var item in sample.Storage ?? [])
        {
            if (item.StableMembership && item.Started <= now && clock.GetElapsedTime(item.Started, now) <= RangeSamplingPolicy.MaximumAge &&
                item.ResidentBytes >= 0 && item.BackedBytes >= 0 && item.Entries >= 0)
                sizes[(item.Group, item.Range)] = item;
        }

        foreach (var route in map.Routes)
        {
            if (!leaders.TryGetValue(route.Owner, out var term))
                continue;

            var labels = $"{{group=\"{route.Owner:D}\",range=\"{route.Id:D}\",term=\"{term}\"}}";
            _ = demand.TryGetValue((route.Owner, route.Id), out var row);
            _ = output.Append(CultureInfo.InvariantCulture, $"squirix_range_window_seconds{labels} {seconds}\n");
            _ = output.Append(CultureInfo.InvariantCulture, $"squirix_range_reads_per_second{labels} {(row?.Reads ?? 0) / seconds}\n");
            _ = output.Append(CultureInfo.InvariantCulture, $"squirix_range_writes_per_second{labels} {(row?.Writes ?? 0) / seconds}\n");
            if (!sizes.TryGetValue((route.Owner, route.Id), out var size))
                continue;

            _ = output.Append(CultureInfo.InvariantCulture, $"squirix_range_resident_bytes{labels} {size.ResidentBytes}\n");
            _ = output.Append(CultureInfo.InvariantCulture, $"squirix_range_backed_bytes{labels} {size.BackedBytes}\n");
            _ = output.Append(CultureInfo.InvariantCulture, $"squirix_range_entries{labels} {size.Entries}\n");
        }
    }
}
