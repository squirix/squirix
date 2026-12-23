using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Single coordinator's consecutive, distinct sampling windows. Never persists local timestamps.</summary>
internal sealed class RangePlacementHistory
{
    internal const int HorizonSeconds = 120;
    private readonly Dictionary<(string Node, Guid Group), Trend> _trends = [];
    private readonly Dictionary<string, long> _sequences = [with(StringComparer.Ordinal)];
    private readonly Dictionary<Guid, (string Leader, ulong Term)> _terms = [];
    private readonly Dictionary<Guid, Streak> _ranges = [];
    private Guid _cluster;
    private ulong _term;
    private ulong _revision;
    private ulong _completed;
    private long _recoveredAt;

    internal enum Result
    {
        /// <summary>The proposal meets the admission requirements.</summary>
        Accepted = 0,

        /// <summary>The observation window is incomplete.</summary>
        Waiting = 1,

        /// <summary>Required observations are absent.</summary>
        Missing = 2,

        /// <summary>The policy has paused placement.</summary>
        Paused = 3,

        /// <summary>A prior change is still pending.</summary>
        Pending = 4,

        /// <summary>The cooldown interval has not elapsed.</summary>
        Cooldown = 5,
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

    internal Result Advance(
        CatalogCheckpoint state,
        ulong coordinatorTerm,
        RangeObservation[] windows,
        IReadOnlyDictionary<string, int> pressure,
        TimeProvider clock)
    {
        if (state.Ranges is not { } map || coordinatorTerm == 0 || windows.Length == 0 ||
            windows.Length != pressure.Count || map.Routes.Length > RangeSamplingPolicy.MaximumCardinality)
            return Reset();

        var now = clock.GetTimestamp();
        if (CheckCoordinator(state, coordinatorTerm, clock, now) is { } blocked)
            return blocked;

        var next = new Dictionary<string, long>(StringComparer.Ordinal);
        var leaders = new Dictionary<Guid, (string Leader, ulong Term)>();
        var demand = new Dictionary<(Guid Group, Guid Range), RangeDemand>();
        var maximum = new Dictionary<Guid, int>();
        var (valid, waiting, restart) = ReadWindows(state, windows, pressure, (clock, now), next, leaders, maximum);
        if (!valid || !ReadDemand(windows, leaders, demand))
            return Reset();

        // Fast polls must not count the same window twice, even if some peers have already rotated.
        if (waiting && !restart)
            return Result.Waiting;
        if (restart)
            _ = Reset();

        foreach (var host in windows)
            TrackGrowth(host, clock);

        if (!TrackRanges(state, leaders, maximum, demand))
            return Reset();

        _sequences.Clear();
        foreach (var pair in next)
            _sequences.Add(pair.Key, pair.Value);
        _terms.Clear();
        foreach (var pair in leaders)
            _terms.Add(pair.Key, pair.Value);
        return Result.Accepted;
    }

    private static bool ReadDemand(
        RangeObservation[] windows,
        Dictionary<Guid, (string Leader, ulong Term)> leaders,
        Dictionary<(Guid Group, Guid Range), RangeDemand> demand)
    {
        foreach (var host in windows)
        {
            foreach (var group in host.Resources.Groups)
            {
                if (!leaders.TryGetValue(group.GroupId, out var leader) || leader != (group.LeaderId, group.Term))
                    return false;
            }

            foreach (var row in host.Demand.Rows)
            {
                if (leaders.TryGetValue(row.Group, out var owner) && string.Equals(owner.Leader, host.Node, StringComparison.Ordinal) &&
                    !demand.TryAdd((row.Group, row.Range), row))
                    return false;
            }
        }

        return true;
    }

    private Result? CheckCoordinator(CatalogCheckpoint state, ulong coordinatorTerm, TimeProvider clock, long now)
    {
        var metadata = state.Ranges!.Metadata;
        var placement = metadata.Placement;
        if (_term != coordinatorTerm || _cluster != state.ClusterId || _completed != placement.CompletedAt)
        {
            _term = coordinatorTerm;
            _cluster = state.ClusterId;
            _completed = placement.CompletedAt;
            _recoveredAt = now;
            _ = Reset();
        }

        if (_revision != state.Revision)
        {
            _revision = state.Revision;
            _ = Reset();
        }

        if (metadata.Policy.Paused || placement.Pending != null || placement.Blocked(clock, _recoveredAt))
        {
            _ = Reset();
            return metadata.Policy.Paused switch
            {
                true => Result.Paused,
                false when placement.Pending != null => Result.Pending,
                _ => Result.Cooldown,
            };
        }

        return null;
    }

    private (bool Valid, bool Waiting, bool Restart) ReadWindows(
        CatalogCheckpoint state,
        RangeObservation[] windows,
        IReadOnlyDictionary<string, int> pressure,
        (TimeProvider Clock, long Now) observation,
        Dictionary<string, long> next,
        Dictionary<Guid, (string Leader, ulong Term)> leaders,
        Dictionary<Guid, int> maximum)
    {
        var (clock, now) = observation;
        var map = state.Ranges!;
        var metadata = map.Metadata;
        var waiting = false;
        var restart = _sequences.Count != windows.Length;
        foreach (var host in windows)
        {
            var sample = host.Demand;
            if (host.Cluster != state.ClusterId || host.Revision != state.Revision || host.MapRevision != map.Revision ||
                !host.Resources.Complete || sample.Policy != RangeSamplingPolicy.From(metadata.Policy) ||
                sample.Confidence(null, clock, now) != RangeConfidence.Idle ||
                clock.GetElapsedTime(sample.Started, sample.Ended) < RangeSamplingPolicy.Duration ||
                clock.GetElapsedTime(sample.Started, sample.Ended) >= RangeSamplingPolicy.MaximumAge ||
                !next.TryAdd(host.Node, sample.Sequence) || !pressure.TryGetValue(host.Node, out var used) || used < 0)
                return default;

            if (!_sequences.TryGetValue(host.Node, out var previous) || sample.Sequence < previous || sample.Sequence - previous > 1)
                restart = true;
            else if (sample.Sequence == previous)
                waiting = true;

            if (!ReadLeaders(host, used, leaders, maximum, ref restart))
                return default;
        }

        return (true, waiting, restart);
    }

    private bool ReadLeaders(
        RangeObservation host,
        int used,
        Dictionary<Guid, (string Leader, ulong Term)> leaders,
        Dictionary<Guid, int> maximum,
        ref bool restart)
    {
        foreach (var group in host.Resources.Groups)
        {
            if (!group.Complete || group.Term == 0 || string.IsNullOrEmpty(group.LeaderId))
                return false;
            maximum[group.GroupId] = Math.Max(maximum.GetValueOrDefault(group.GroupId), used);
            if (!string.Equals(group.LeaderId, host.Node, StringComparison.Ordinal))
                continue;
            if (!leaders.TryAdd(group.GroupId, (host.Node, group.Term)))
                return false;
            if (!_terms.TryGetValue(group.GroupId, out var old) || old != (host.Node, group.Term))
                restart = true;
        }

        return true;
    }

    private bool TrackRanges(
        CatalogCheckpoint state,
        Dictionary<Guid, (string Leader, ulong Term)> leaders,
        Dictionary<Guid, int> maximum,
        Dictionary<(Guid Group, Guid Range), RangeDemand> demand)
    {
        var map = state.Ranges!;
        var metadata = map.Metadata;
        foreach (var route in map.Routes)
        {
            if (!leaders.ContainsKey(route.Owner))
                return false;
            var load = maximum[route.Owner];
            var row = demand.GetValueOrDefault((route.Owner, route.Id));
            var quiet = row == null || (row.Refusals == 0 && row.Failures == 0 && row.Ambiguous == 0 &&
                row.Expirations == 0 && row.Evictions == 0 && row.TransferBytes == 0);
            var busy = row is { Completed: >= RangeSamplingPolicy.MinimumRequests };
            var idle = row == null || (row.Completed == 0 && row.ReplicaWrites == 0);
            _ranges[route.Id] = For(route.Id).Next(
                quiet && busy && load >= metadata.Policy.High,
                quiet && idle && load < metadata.Policy.Low,
                load);
        }

        return true;
    }

    /// <summary>
    /// Forecast only repeatable growth over two distinct sweeps. Never project a decrease.
    /// A group cannot be credited with more than the concurrent growth of its host's RSS.
    /// </summary>
    /// <param name="host">The host under consideration.</param>
    /// <param name="clock">The time source for the observation.</param>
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
                var elapsed = Math.Max(host.Resources.WindowTicks, clock.GetElapsedTime(prior.Started, item.Started).Ticks);
                var delta = Math.Min(next.Bytes - prior.Bytes, next.Resident - prior.Resident);
                if (delta > 0 && elapsed <= RangeSamplingPolicy.MaximumAge.Ticks)
                {
                    var growth = RangePlacementMath.Scale(delta, HorizonSeconds * TimeSpan.TicksPerSecond, elapsed);
                    next = next with { Previous = growth, Growth = Math.Min(growth, prior.Previous) };
                    total = checked(total + next.Growth);
                    ceiling = Math.Max(ceiling, RangePlacementMath.Scale(
                        next.Resident - prior.Resident,
                        HorizonSeconds * TimeSpan.TicksPerSecond,
                        elapsed));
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
                _trends[key] = trend with { Growth = RangePlacementMath.Scale(trend.Growth, ceiling, total) };
        }
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct Streak(int Hot, int Cold, int Noise)
    {
        internal int Previous { get; init; }
        internal int Penultimate { get; init; }

        internal Streak Next(bool hot, bool cold, int pressure) =>
            new(
                hot ? Math.Min(3, Hot + 1) : 0,
                cold ? Math.Min(12, Cold + 1) : 0,
                NoiseBand(hot, pressure))
            {
                Penultimate = Previous,
                Previous = pressure,
            };

        private int NoiseBand(bool hot, int pressure)
        {
            if (!hot || Hot <= 0)
                return 200;

            var previous = Math.Abs(pressure - Previous);
            var earlier = Hot > 1 ? Math.Max(Math.Abs(pressure - Penultimate), Math.Abs(Previous - Penultimate)) : 0;
            return Math.Max(200, Math.Max(previous, earlier));
        }
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    private readonly record struct Trend(long Started, long Bytes, long Resident, long Previous, long Growth);
}
