using System;
using System.Collections.Generic;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Single-consumer interval calculation. The first reading of a log instance establishes its baseline.</summary>
internal sealed class RangeResourceWindow
{
    internal const int MaxGroups = 256;
    private Dictionary<Guid, Previous> _prior = [];
    private long _time;
    private long _cpu = -1;
    private GroupResourceCounters? _catalog;

    internal void Reset()
    {
        _cpu = -1;
        _prior.Clear();
        _catalog = null;
    }

    internal RangeHostResources Capture(
        TimeProvider clock,
        long cpu,
        (long Resident, long Backed) memory,
        IReadOnlyList<Input> inputs,
        int expected,
        bool traffic,
        GroupResourceCounters? catalog = null)
    {
        if (inputs.Count > MaxGroups)
            return RangeHostResources.Missing;

        var (resident, backed) = memory;
        var (now, elapsed, consumed) = Interval(clock, cpu);
        var groups = new RangeGroupResources[inputs.Count];
        var next = new Dictionary<Guid, Previous>(inputs.Count);

        // The validated directory, rather than a missing registry, can establish zero local assignments.
        var complete = inputs.Count == expected && elapsed > 0 && ReferenceEquals(catalog, _catalog);
        var metadata = catalog?.Drain() ?? default;
        var catalogNetwork = complete && traffic ? Add(metadata.AppendBytes, metadata.TransferBytes) : -1;
        var catalogDisk = complete ? metadata.DiskBytes : -1;
        var catalogFlush = complete ? metadata.FlushTicks : -1;
        var network = catalogNetwork;
        long transfers = 0;
        var written = catalogDisk;
        var flush = catalogFlush;
        for (var i = 0; i < inputs.Count; i++)
        {
            if (!TrySample(inputs[i], clock, now, elapsed, traffic, next, out var group))
                return RangeHostResources.Missing;

            groups[i] = group;
            network = Add(network, group.NetworkBytes);
            transfers = Add(transfers, group.TransferBytes);
            written = Add(written, group.DiskBytes);
            flush = group.FlushTicks < 0 || flush < 0 ? -1 : Math.Max(flush, group.FlushTicks);
        }

        _time = now;
        _cpu = cpu;
        _catalog = catalog;
        _prior = next;
        Array.Sort(groups, static (a, b) => a.GroupId.CompareTo(b.GroupId));
        if (!complete)
            network = transfers = written = flush = -1;
        complete &= Valid(consumed, resident, backed, network, written, flush, groups);
        return new RangeHostResources(elapsed, consumed, resident, backed, network, written, flush, groups, complete)
        {
            TransferBytes = traffic ? transfers : -1,
            CatalogNetworkBytes = catalogNetwork,
            CatalogDiskBytes = catalogDisk,
            CatalogFlushTicks = catalogFlush,
        };
    }

    private static bool Valid(long consumed, long resident, long backed, long network, long written, long flush, RangeGroupResources[] groups)
    {
        var complete = consumed >= 0 && resident >= 0 && backed >= 0 && network >= 0 && written >= 0 && flush >= 0;
        foreach (var group in groups)
            complete &= group.Complete;
        return complete;
    }

    private static string? ResolveLeader(in ReplicaStatusSnapshot status, in GroupLeaderView view)
    {
        var leader = (view.HasAuthority, status.HasAuthority) switch
        {
            (true, true) => status.NodeId,
            (false, false) when view.HasLeader && view.Known.Term == view.Term => view.Known.NodeId,
            _ => null,
        };
        if (ReplicaReadiness.Evaluate(in status) != ReplicaReadinessVerdict.Ready || !status.HasMajorityContact ||
            !view.Served || view.Term == 0 || view.Term != status.CurrentTerm ||
            status.ObservedTerm > view.Term || view.HighestObservedTerm > view.Term)
            leader = null;
        return leader;
    }

    private static long? LastCaughtUp(long lag, long now, bool continuous, in Previous last, ulong term, string? leader)
    {
        // Elapsed since the last known caught-up sample is a conservative bound. Never infer
        // seconds from an entry count, or carry a baseline across a change of leader or term.
        if (lag == 0)
            return now;

        return lag > 0 && continuous && last.Term == term && string.Equals(last.Leader, leader, StringComparison.Ordinal)
            ? last.CaughtUp
            : null;
    }

    private static long Lag(in ReplicaStatusSnapshot status)
    {
        if (status.LastAppliedIndex > status.CommitIndex || status.CommitIndex > status.LastLogIndex ||
            status.IsLeader != status.HasAuthority ||
            (status.HasAuthority && (!status.WriteQuorumAvailable || !status.ReportsCopies ||
                status.Peers.Count != status.ReplicaCount - 1)))
            return -1;

        var lag = status.LastLogIndex - status.LastAppliedIndex;

        // Only the leader reports peer progress. A retained match index on a recovering slot
        // does not establish that the current replica has caught up.
        if (!status.HasAuthority)
            return long.CreateSaturating(lag);
        foreach (var peer in status.Peers)
        {
            if (!string.Equals(peer.State, ReplicaParticipantStateNames.Of(ReplicaParticipantState.Ready), StringComparison.Ordinal))
                return -1;
            lag = Math.Max(lag, peer.LagEntries);
        }

        return long.CreateSaturating(lag);
    }

    private static long Add(long left, long right) =>
        left < 0 || right < 0 || long.MaxValue - left < right ? -1 : left + right;

    private (long Now, long Elapsed, long Consumed) Interval(TimeProvider clock, long cpu)
    {
        var now = clock.GetTimestamp();
        var elapsed = _cpu < 0 || now <= _time ? -1 : clock.GetElapsedTime(_time, now).Ticks;
        if (elapsed >= RangeSamplingPolicy.MaximumAge.Ticks)
            elapsed = -1;
        var consumed = elapsed > 0 && cpu >= _cpu ? cpu - _cpu : -1;
        return (now, elapsed, consumed);
    }

    private bool TrySample(
        in Input input,
        TimeProvider clock,
        long now,
        long elapsed,
        bool traffic,
        Dictionary<Guid, Previous> next,
        out RangeGroupResources group)
    {
        group = default;
        var status = input.Status;
        var view = input.View;
        var leader = ResolveLeader(in status, in view);
        var io = input.Counters.Drain();
        var continuous = _prior.TryGetValue(input.Id, out var last) && ReferenceEquals(input.Counters, last.Counters) && elapsed > 0;
        var lag = leader == null ? -1 : Lag(in status);
        var clean = LastCaughtUp(lag, now, continuous, in last, view.Term, leader);
        var lagTicks = clean != null ? clock.GetElapsedTime(clean.Value, now).Ticks : -1;
        if (!next.TryAdd(input.Id, new Previous(input.Counters, leader, view.Term, clean)))
            return false;

        var bytes = continuous && traffic ? Add(io.AppendBytes, io.TransferBytes) : -1;
        var transfer = continuous && traffic ? io.TransferBytes : -1;
        var disk = continuous ? io.DiskBytes : -1;
        var peak = continuous ? io.FlushTicks : -1;
        var valid = bytes >= 0 && disk >= 0 && peak >= 0 && lagTicks >= 0 && last.Term == view.Term && string.Equals(last.Leader, leader, StringComparison.Ordinal);
        group = new RangeGroupResources(input.Id, leader, view.Term, lag, lagTicks, peak, bytes, disk, valid) { TransferBytes = transfer };
        return true;
    }

    internal readonly record struct Input(Guid Id, ReplicaStatusSnapshot Status, GroupLeaderView View, GroupResourceCounters Counters);

    private readonly record struct Previous(GroupResourceCounters Counters, string? Leader, ulong Term, long? CaughtUp);
}
