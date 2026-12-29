using System;
using System.Collections.Generic;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>One collector per host. The sampler detaches a window before allocating or sorting snapshots.</summary>
internal sealed class RangeTelemetry : IRangeDemandMeter
{
    private readonly TimeProvider _clock;
    private readonly Lock _gate = new();
    private Dictionary<(Guid Group, Guid Range), Counter> _active = [];
    private Dictionary<Guid, RangeRoute>? _bounds;
    private RangeObservation? _latest;
    private bool _missing;
    private RangeSamplingPolicy _policy;
    private Dictionary<Guid, (Guid Target, ulong Through)>? _prefixes;
    private long _sequence;
    private long _start;

    internal RangeTelemetry(TimeProvider clock)
    {
        _clock = clock;
        _start = clock.GetTimestamp();
    }

    internal RangeObservation? Latest => Volatile.Read(ref _latest);

    public void Client(Guid group, Guid range, ulong hash, bool write, long bytes, (long LatencyTicks, long QueueTicks) timing, RangeClientOutcome outcome)
    {
        lock (_gate)
        {
            if (bytes is < 0 or > uint.MaxValue || timing.LatencyTicks < 0 || timing.QueueTicks < 0 || timing.QueueTicks > timing.LatencyTicks ||
                outcome is < RangeClientOutcome.Success or > RangeClientOutcome.Failed)
            {
                _missing = true;
                return;
            }

            if (Get(group, range) is not { } counter)
                return;
            counter.Bytes += bytes;
            counter.Queue = AddDuration(counter.Queue, timing.QueueTicks);
            counter.Service = AddDuration(counter.Service, timing.LatencyTicks - timing.QueueTicks);

            switch (outcome)
            {
                case RangeClientOutcome.Success:
                    if (!RecordLoad(counter, group, range, hash, write, bytes))
                        return;

                    if (write)
                        counter.Writes++;
                    else
                        counter.Reads++;
                    (counter.Sketch ??= new RangeDemandSketch()).Observe(hash, timing.LatencyTicks);
                    break;
                case RangeClientOutcome.Failed:
                    counter.Failures++;
                    break;
                case RangeClientOutcome.Ambiguous:
                    counter.Ambiguous++;
                    break;
                case RangeClientOutcome.Refused:
                case RangeClientOutcome.LocalGrant:
                case RangeClientOutcome.Capacity:
                    counter.Refusals++;
                    if (outcome == RangeClientOutcome.LocalGrant)
                        counter.Local++;
                    if (outcome == RangeClientOutcome.Capacity)
                        counter.Full++;
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(outcome));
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
            counter.Apply = AddDuration(counter.Apply, elapsedTicks);
            counter.ReplicaWrites++;
            counter.ReplicaBytes += bytes;
            if (expired)
                counter.Expirations++;
            if (evictedRange is { } victim && Get(group, victim) is { } owner)
                owner.Evictions++;
        }
    }

    internal void Publish(RangeObservation? observation) => Volatile.Write(ref _latest, observation);

    internal RangeDemandWindow Rotate(RangeSamplingPolicy next, RangeCatalogState? catalog = null)
    {
        Dictionary<Guid, RangeRoute>? bounds = null;
        Dictionary<Guid, (Guid Target, ulong Through)>? prefixes = null;
        if (catalog != null)
        {
            if (catalog.Routes.IsDefaultOrEmpty || catalog.Routes.Length > next.MaximumRanges)
            {
                next = default;
            }
            else
            {
                bounds = [with(catalog.Routes.Length)];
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
            complete = !_missing && previous.Valid && previous == next && duration >= RangeSamplingPolicy.Duration && duration < RangeSamplingPolicy.MaximumAge;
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
        var i = 0;
        foreach (var (id, value) in frozen)
            rows[i++] = value.Snapshot(id.Group, id.Range);
        Array.Sort(rows, static (a, b) => a.Group == b.Group ? a.Range.CompareTo(b.Range) : a.Group.CompareTo(b.Group));
        return new RangeDemandWindow(previous, sequence, start, end, complete, rows);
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
                counter.Transfer = AddDuration(counter.Transfer, elapsedTicks);
                counter.TransferBytes += bytes;
            }
        }
    }

    private long AddDuration(long sum, long ticks)
    {
        if (ticks >= 0 && ticks <= long.MaxValue - sum)
            return sum + ticks;

        _missing = true;
        return sum;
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

            counter = new Counter();
            _active.Add((group, range), counter);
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

    private bool RecordLoad(Counter counter, Guid group, Guid range, ulong hash, bool write, long bytes)
    {
        if (_bounds != null)
        {
            if (!_bounds.TryGetValue(range, out var route) || hash < route.Start || hash >= route.End || (route.Owner != group &&
                                                                                                          (_prefixes == null || !_prefixes.TryGetValue(range, out var prefix) ||
                                                                                                           prefix.Target != group || hash > prefix.Through)))
            {
                _missing = true;
                return false;
            }

            (counter.Load ??= new RangeLoadBins(route.Start, route.End)).Observe(hash, write, bytes);
        }

        return true;
    }

    private sealed class Counter
    {
        internal long Ambiguous { get; set; }

        internal long Apply { get; set; }

        internal long Bytes { get; set; }

        internal int Events { get; set; }

        internal long Evictions { get; set; }

        internal long Expirations { get; set; }

        internal long Failures { get; set; }

        internal long Full { get; set; }

        internal RangeLoadBins? Load { get; set; }

        internal long Local { get; set; }

        internal long Queue { get; set; }

        internal long Reads { get; set; }

        internal long Refusals { get; set; }

        internal long ReplicaBytes { get; set; }

        internal long ReplicaWrites { get; set; }

        internal long Service { get; set; }

        internal RangeDemandSketch? Sketch { get; set; }

        internal long Transfer { get; set; }

        internal long TransferBytes { get; set; }

        internal long Writes { get; set; }

        internal RangeDemand Snapshot(Guid group, Guid range) => new(
            group,
            range,
            Reads,
            Writes,
            Bytes,
            Queue,
            Refusals,
            Failures,
            Ambiguous,
            Local,
            Full,
            ReplicaWrites,
            ReplicaBytes,
            Expirations,
            Evictions,
            TransferBytes,
            Sketch?.Histogram() ?? [],
            Sketch?.Keys() ?? [])
        {
            ServiceTicks = Service,
            ApplyTicks = Apply,
            TransferTicks = Transfer,
            Bins = Load?.Snapshot() ?? [],
        };
    }
}
