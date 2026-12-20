using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Single coordinator's consecutive, distinct sampling windows. Never persists local timestamps.</summary>
internal sealed class RangePlacementHistory
{
    internal const int HorizonSeconds = 120;
    private readonly Dictionary<(string Node, Guid Group), Trend> _trends = [];
    private readonly Dictionary<string, long> _sequences = new(StringComparer.Ordinal);
    private readonly Dictionary<Guid, (string Leader, ulong Term)> _terms = [];
    private readonly Dictionary<Guid, Streak> _ranges = [];
    private Guid _cluster;
    private ulong _term;
    private ulong _revision;
    private ulong _completed;
    private long _recoveredAt;

    internal enum Result
    {
        Accepted,
        Waiting,
        Missing,
        Paused,
        Pending,
        Cooldown,
    }

    internal readonly record struct Streak(int Hot, int Cold, int Noise)
    {
        internal int Previous { get; init; }
        internal int Penultimate { get; init; }

        internal Streak Next(bool hot, bool cold, int pressure) =>
            new(hot ? Math.Min(3, Hot + 1) : 0, cold ? Math.Min(12, Cold + 1) : 0,
                Math.Max(200, hot && Hot > 0 ? Math.Max(Math.Abs(pressure - Previous), Hot > 1 ?
                    Math.Max(Math.Abs(pressure - Penultimate), Math.Abs(Previous - Penultimate)) : 0) : 0))
            {
                Penultimate = Previous,
                Previous = pressure,
            };
    }

    internal Streak For(Guid range) => _ranges.GetValueOrDefault(range);

    internal long Growth(string node, Guid group) => _trends.GetValueOrDefault((node, group)).Growth;

    internal Result Reset()
    {
        _sequences.Clear();
        _terms.Clear();
        _ranges.Clear();
        _trends.Clear();
        return Result.Missing;
    }

    internal Result Advance(CatalogCheckpoint state, ulong coordinatorTerm, RangeObservation[] windows,
        IReadOnlyDictionary<string, int> pressure, TimeProvider clock)
    {
        if (state.Ranges is not { } map || coordinatorTerm == 0 || windows.Length == 0 ||
            windows.Length != pressure.Count || map.Routes.Length > RangeSamplingPolicy.MaximumCardinality)
            return Reset();

        var metadata = map.Metadata;
        var placement = metadata.Placement;
        long now = clock.GetTimestamp();
        if (_term != coordinatorTerm || _cluster != state.ClusterId || _completed != placement.CompletedAt)
        {
            _term = coordinatorTerm;
            _cluster = state.ClusterId;
            _completed = placement.CompletedAt;
            _recoveredAt = now;
            Reset();
        }

        if (_revision != state.Revision)
        {
            _revision = state.Revision;
            Reset();
        }

        if (metadata.Policy.Paused || placement.Pending != null || placement.Blocked(clock, _recoveredAt))
        {
            Reset();
            return metadata.Policy.Paused ? Result.Paused : placement.Pending != null ? Result.Pending : Result.Cooldown;
        }

        var next = new Dictionary<string, long>(StringComparer.Ordinal);
        var leaders = new Dictionary<Guid, (string Leader, ulong Term)>();
        var demand = new Dictionary<(Guid Group, Guid Range), RangeDemand>();
        var maximum = new Dictionary<Guid, int>();
        bool waiting = false;
        bool restart = _sequences.Count != windows.Length;
        foreach (var host in windows)
        {
            var sample = host.Demand;
            if (host.Cluster != state.ClusterId || host.Revision != state.Revision || host.MapRevision != map.Revision ||
                !host.Resources.Complete || sample.Policy != RangeSamplingPolicy.From(metadata.Policy) ||
                sample.Confidence(null, clock, now) != RangeConfidence.Idle ||
                clock.GetElapsedTime(sample.Started, sample.Ended) < RangeSamplingPolicy.Duration ||
                clock.GetElapsedTime(sample.Started, sample.Ended) >= RangeSamplingPolicy.MaximumAge ||
                !next.TryAdd(host.Node, sample.Sequence) || !pressure.TryGetValue(host.Node, out int used) || used < 0)
                return Reset();

            if (!_sequences.TryGetValue(host.Node, out long previous) || sample.Sequence < previous || sample.Sequence - previous > 1)
                restart = true;
            else if (sample.Sequence == previous)
                waiting = true;

            foreach (var group in host.Resources.Groups)
            {
                if (!group.Complete || group.Term == 0 || string.IsNullOrEmpty(group.LeaderId))
                    return Reset();
                maximum[group.GroupId] = Math.Max(maximum.GetValueOrDefault(group.GroupId), used);
                if (group.LeaderId != host.Node)
                    continue;
                if (!leaders.TryAdd(group.GroupId, (host.Node, group.Term)))
                    return Reset();
                if (!_terms.TryGetValue(group.GroupId, out var old) || old != (host.Node, group.Term))
                    restart = true;
            }
        }

        foreach (var host in windows)
        {
            foreach (var group in host.Resources.Groups)
            {
                if (!leaders.TryGetValue(group.GroupId, out var leader) || leader != (group.LeaderId, group.Term))
                    return Reset();
            }

            foreach (var row in host.Demand.Rows)
            {
                if (leaders.TryGetValue(row.Group, out var owner) && owner.Leader == host.Node &&
                    !demand.TryAdd((row.Group, row.Range), row))
                    return Reset();
            }
        }

        // Fast polls must not count the same window twice, even if some peers have already rotated.
        if (waiting && !restart)
            return Result.Waiting;
        if (restart)
            Reset();

        foreach (var host in windows)
            TrackGrowth(host, clock);

        foreach (var route in map.Routes)
        {
            if (!leaders.ContainsKey(route.Owner))
                return Reset();
            int load = maximum[route.Owner];
            var row = demand.GetValueOrDefault((route.Owner, route.Id));
            bool quiet = row == null || (row.Refusals == 0 && row.Failures == 0 && row.Ambiguous == 0 &&
                row.Expirations == 0 && row.Evictions == 0 && row.TransferBytes == 0);
            bool busy = row is { Completed: >= RangeSamplingPolicy.MinimumRequests };
            bool idle = row == null || (row.Completed == 0 && row.ReplicaWrites == 0);
            _ranges[route.Id] = For(route.Id).Next(quiet && busy && load >= metadata.Policy.High,
                quiet && idle && load < metadata.Policy.Low, load);
        }

        _sequences.Clear();
        foreach (var pair in next)
            _sequences.Add(pair.Key, pair.Value);
        _terms.Clear();
        foreach (var pair in leaders)
            _terms.Add(pair.Key, pair.Value);
        return Result.Accepted;
    }

    // Forecast only repeatable growth over two distinct sweeps. Never project a decrease.
    // A group cannot be credited with more than the concurrent growth of its host's RSS.
    private void TrackGrowth(RangeObservation host, TimeProvider clock)
    {
        long total = 0;
        long ceiling = 0;
        foreach (var replica in host.Resources.Groups)
        {
            var key = (host.Node, replica.GroupId);
            if (!host.TryStorage(replica.GroupId, null, clock, out var item) || !item.StableMembership ||
                item.ResidentBytes < 0 || item.ResidentBytes > host.Resources.ResidentBytes)
            {
                _ = _trends.Remove(key);
                continue;
            }

            var next = new Trend(item.Started, item.ResidentBytes, host.Resources.ResidentBytes, 0, 0);
            if (_trends.TryGetValue(key, out var prior) && item.Started > prior.Started)
            {
                long elapsed = Math.Max(host.Resources.WindowTicks, clock.GetElapsedTime(prior.Started, item.Started).Ticks);
                long delta = Math.Min(next.Bytes - prior.Bytes, next.Resident - prior.Resident);
                if (delta > 0 && elapsed <= RangeSamplingPolicy.MaximumAge.Ticks)
                {
                    long growth = RangePlacementFrame.Scale(delta, HorizonSeconds * TimeSpan.TicksPerSecond, elapsed);
                    next = next with { Previous = growth, Growth = Math.Min(growth, prior.Previous) };
                    total = checked(total + next.Growth);
                    ceiling = Math.Max(ceiling, RangePlacementFrame.Scale(next.Resident - prior.Resident,
                        HorizonSeconds * TimeSpan.TicksPerSecond, elapsed));
                }
            }
            _trends[key] = next;
        }

        if (total <= ceiling)
            return;
        foreach (var replica in host.Resources.Groups)
        {
            var key = (host.Node, replica.GroupId);
            if (_trends.TryGetValue(key, out var trend))
                _trends[key] = trend with { Growth = RangePlacementFrame.Scale(trend.Growth, ceiling, total) };
        }
    }

    private readonly record struct Trend(long Started, long Bytes, long Resident, long Previous, long Growth);
}
