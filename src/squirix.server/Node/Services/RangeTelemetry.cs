using System;
using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

internal enum RangeConfidence
{
    Missing,
    Stale,
    Idle,
    Sparse,
    Ready,
}

/// <summary>Version one uses ten-second monotonic windows. Never treat missing data as a cold range.</summary>
internal readonly record struct RangeSamplingPolicy(int Version, ulong Revision, int MaximumRanges)
{
    internal const int MaximumCardinality = RangeCatalogPolicy.MaximumObservedRanges;
    internal const int MinimumRequests = 100;
    internal static readonly TimeSpan Duration = TimeSpan.FromSeconds(10);
    internal static readonly TimeSpan MaximumAge = TimeSpan.FromSeconds(20);

    internal static RangeSamplingPolicy From(RangeCatalogPolicy policy) =>
        new(policy.Version, policy.Revision, MaximumCardinality);

    internal bool Valid => Version == 1 && Revision > 0 && MaximumRanges is > 0 and <= MaximumCardinality;
}

internal sealed record RangeDemand(
    Guid Group, Guid Range, long Reads, long Writes, long ClientBytes, long QueueTicks,
    long Refusals, long Failures, long Ambiguous, long LocalGrantExhaustions, long CapacityExhaustions,
    long ReplicaWrites, long ReplicaBytes, long Expirations, long Evictions, long TransferBytes,
    long[] Histogram, RangeDemandKey[] Keys)
{
    // Occupied wall time, not CPU time. Replication, client execution and transfer can overlap.
    internal long ServiceTicks { get; init; }
    internal long ApplyTicks { get; init; }
    internal long TransferTicks { get; init; }

    internal RangeLoadBin[] Bins { get; init; } = [];

    internal long Completed => Reads + Writes;
    internal long? P99Ticks => RangeDemandSketch.TryP99(Histogram, out var ticks) ? ticks : null;
}

internal sealed record RangeDemandWindow(
    RangeSamplingPolicy Policy, long Sequence, long Started, long Ended, bool Complete, RangeDemand[] Rows)
{
    internal RangeConfidence Confidence(RangeDemand? row, TimeProvider clock, long now)
    {
        if (!Complete || !Policy.Valid || Sequence <= 0 || Ended <= Started || now < Ended)
            return RangeConfidence.Missing;
        if (clock.GetElapsedTime(Ended, now) > RangeSamplingPolicy.MaximumAge)
            return RangeConfidence.Stale;
        if (row == null || row.Completed == 0)
            return row is { Refusals: > 0 } or { Failures: > 0 } or { Ambiguous: > 0 }
                ? RangeConfidence.Sparse : RangeConfidence.Idle;
        return row.Completed >= RangeSamplingPolicy.MinimumRequests ? RangeConfidence.Ready : RangeConfidence.Sparse;
    }
}

/// <summary>One collector per host. The sampler detaches a window before allocating or sorting snapshots.</summary>
internal sealed class RangeTelemetry : IRangeDemandMeter
{
    private readonly object _gate = new();
    private readonly TimeProvider _clock;
    private Dictionary<(Guid Group, Guid Range), Counter> _active = [];
    private RangeSamplingPolicy _policy;
    private Dictionary<Guid, RangeRoute>? _bounds;
    private Dictionary<Guid, (Guid Target, ulong Through)>? _prefixes;
    private long _start;
    private long _sequence;
    private bool _missing;
    private RangeObservation? _latest;

    internal RangeObservation? Latest => Volatile.Read(ref _latest);

    internal void Publish(RangeObservation? observation) => Volatile.Write(ref _latest, observation);

    internal RangeTelemetry(TimeProvider clock)
    {
        _clock = clock;
        _start = clock.GetTimestamp();
    }

    public void Client(Guid group, Guid range, ulong hash, bool write, long bytes, long latencyTicks, long queueTicks, RangeClientOutcome outcome)
    {
        lock (_gate)
        {
            if (bytes is < 0 or > uint.MaxValue || latencyTicks < 0 || queueTicks < 0 || queueTicks > latencyTicks ||
                outcome is < RangeClientOutcome.Success or > RangeClientOutcome.Failed)
            {
                _missing = true;
                return;
            }

            if (Get(group, range) is not { } counter)
                return;
            counter.Bytes += bytes;
            AddDuration(ref counter.Queue, queueTicks);
            AddDuration(ref counter.Service, latencyTicks - queueTicks);

            switch (outcome)
            {
                case RangeClientOutcome.Success:
                    if (_bounds != null)
                    {
                        if (!_bounds.TryGetValue(range, out var route) || hash < route.Start || hash >= route.End ||
                            (route.Owner != group && (_prefixes == null || !_prefixes.TryGetValue(range, out var prefix) ||
                             prefix.Target != group || hash > prefix.Through)))
                        {
                            _missing = true;
                            return;
                        }

                        (counter.Load ??= new(route.Start, route.End)).Observe(hash, write, bytes);
                    }

                    if (write)
                        counter.Writes++;
                    else
                        counter.Reads++;
                    (counter.Sketch ??= new()).Observe(hash, latencyTicks);
                    break;
                case RangeClientOutcome.Failed:
                    counter.Failures++;
                    break;
                case RangeClientOutcome.Ambiguous:
                    counter.Ambiguous++;
                    break;
                default:
                    counter.Refusals++;
                    if (outcome == RangeClientOutcome.LocalGrant)
                        counter.Local++;
                    if (outcome == RangeClientOutcome.Capacity)
                        counter.Full++;
                    break;
            }
        }
    }

    internal void Applied(Guid group, Guid range, int bytes, bool expired, Guid? evictedRange, long elapsedTicks = 0)
    {
        lock (_gate)
        {
            if (bytes < 0)
            {
                _missing = true;
                return;
            }

            if (Get(group, range) is not { } counter)
                return;
            AddDuration(ref counter.Apply, elapsedTicks);
            counter.ReplicaWrites++;
            counter.ReplicaBytes += bytes;
            if (expired)
                counter.Expirations++;
            if (evictedRange is { } victim && Get(group, victim) is { } owner)
                owner.Evictions++;
        }
    }

    internal void Transfer(Guid group, Guid range, int bytes, long elapsedTicks = 0)
    {
        lock (_gate)
        {
            if (bytes < 0)
            {
                _missing = true;
                return;
            }

            if (Get(group, range) is { } counter)
            {
                AddDuration(ref counter.Transfer, elapsedTicks);
                counter.TransferBytes += bytes;
            }
        }
    }

    internal RangeDemandWindow Rotate(RangeSamplingPolicy next, RangeCatalogState? catalog = null)
    {
        Dictionary<Guid, RangeRoute>? bounds = null;
        Dictionary<Guid, (Guid Target, ulong Through)>? prefixes = null;
        if (catalog != null)
        {
            if (catalog.Routes.IsDefaultOrEmpty || catalog.Routes.Length > next.MaximumRanges)
                next = default;
            else
            {
                bounds = new(catalog.Routes.Length);
                foreach (var route in catalog.Routes)
                    bounds.Add(route.Id, route);
                foreach (var overlay in catalog.Metadata.Overlays)
                    (prefixes ??= [])[overlay.Parent] = (overlay.Target, RangePartitioner.Hash(overlay.Key));
            }
        }

        Dictionary<(Guid Group, Guid Range), Counter> frozen;
        long start, end, sequence;
        bool complete;
        RangeSamplingPolicy previous;
        lock (_gate)
        {
            end = _clock.GetTimestamp();
            start = _start;
            previous = _policy;
            var duration = _clock.GetElapsedTime(start, end);
            complete = !_missing && previous.Valid && previous == next &&
                duration >= RangeSamplingPolicy.Duration && duration < RangeSamplingPolicy.MaximumAge;
            frozen = _active;
            _active = [];
            sequence = ++_sequence;
            _start = end;
            _policy = next;
            _bounds = bounds;
            _prefixes = prefixes;
            _missing = false;
        }

        var rows = new RangeDemand[frozen.Count];
        int i = 0;
        foreach (var (id, value) in frozen)
            rows[i++] = value.Snapshot(id.Group, id.Range);
        Array.Sort(rows, static (a, b) => a.Group == b.Group ? a.Range.CompareTo(b.Range) : a.Group.CompareTo(b.Group));
        return new(previous, sequence, start, end, complete, rows);
    }

    private void AddDuration(ref long sum, long ticks)
    {
        if (ticks < 0 || ticks > long.MaxValue - sum)
            _missing = true;
        else
            sum += ticks;
    }

    private Counter? Get(Guid group, Guid range)
    {
        if (!_policy.Valid || _missing)
            return null;
        if (group == Guid.Empty || range == Guid.Empty)
        {
            _missing = true;
            return null;
        }

        if (!_active.TryGetValue((group, range), out var counter))
        {
            if (_active.Count >= _policy.MaximumRanges)
            {
                _missing = true;
                return null;
            }

            _active.Add((group, range), counter = new());
        }

        // Even maximum-sized byte samples cannot overflow a signed 64-bit total.
        if (counter.Events == int.MaxValue)
        {
            _missing = true;
            return null;
        }

        counter.Events++;
        return counter;
    }

    private sealed class Counter
    {
        internal int Events;
        internal long Service, Apply, Transfer;
        internal long Reads, Writes, Bytes, Queue, Refusals, Failures, Ambiguous, Local, Full;
        internal long ReplicaWrites, ReplicaBytes, Expirations, Evictions, TransferBytes;
        internal RangeDemandSketch? Sketch;
        internal RangeLoadBins? Load;

        internal RangeDemand Snapshot(Guid group, Guid range) =>
            new(group, range, Reads, Writes, Bytes, Queue, Refusals, Failures, Ambiguous, Local, Full,
                ReplicaWrites, ReplicaBytes, Expirations, Evictions, TransferBytes,
                Sketch?.Histogram() ?? [], Sketch?.Keys() ?? [])
            {
                ServiceTicks = Service,
                ApplyTicks = Apply,
                TransferTicks = Transfer,
                Bins = Load?.Snapshot() ?? [],
            };
    }
}
