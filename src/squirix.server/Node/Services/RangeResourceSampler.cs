using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Local gauges and interval totals. All durations use TimeSpan ticks, missing quantities are -1.</summary>
internal sealed record RangeHostResources(long WindowTicks, long CpuTicks, long ResidentBytes, long BackedBytes,
    long NetworkBytes, long DiskBytes, long FlushTicks, RangeGroupResources[] Groups, bool Complete)
{
    internal static RangeHostResources Missing { get; } = new(-1, -1, -1, -1, -1, -1, -1, [], false);

    internal long TransferBytes { get; init; } = -1;
    internal long CatalogNetworkBytes { get; init; } = -1;
    internal long CatalogDiskBytes { get; init; } = -1;
    internal long CatalogFlushTicks { get; init; } = -1;
}

/// <summary>NetworkBytes counts replicated AppendEntries payload in both directions. TransferBytes is its handoff subset.</summary>
internal readonly record struct RangeGroupResources(Guid GroupId, string? LeaderId, ulong Term, long LagEntries,
    long LagTicks, long FlushTicks, long NetworkBytes, long DiskBytes, bool Complete)
{
    internal long TransferBytes { get; init; } = -1;
}

/// <summary>Observes the local replica registry only. No probe, election or peer request is initiated here.</summary>
internal sealed class RangeResourceSampler
{
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupRegistry? _registry;
    private readonly IReplicaStatusSource? _status;
    private readonly PayloadStore? _payloads;
    private readonly CatalogHostState? _catalog;
    private readonly bool _traffic;
    private readonly RangeResourceWindow _window = new();
    private int _capturing;

    internal RangeResourceSampler(TimeProvider clock, ReplicaGroupRegistry? registry, IReplicaStatusSource? status,
        IReplicaRpcGateway? gateway, PayloadStore? payloads, CatalogHostState? catalog)
    {
        _clock = clock;
        _registry = registry;
        _status = status;
        _payloads = payloads;
        _catalog = catalog;
        if (registry != null && gateway is IReplicaTrafficSource source)
        {
            source.Traffic.Observe(registry);
            _traffic = true;
        }
    }

    internal async ValueTask<RangeHostResources> CaptureAsync(CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (_registry == null || _status == null || Interlocked.Exchange(ref _capturing, 1) != 0)
            return RangeHostResources.Missing;

        bool captured = false;
        try
        {
            if (_catalog?.Current is not { Ranges.Revision: > 0, Groups: { } directory, Membership: { } membership } current ||
                !membership.Contains(_catalog.LocalNodeId))
                return RangeHostResources.Missing;

            var snapshots = await _status.GetSnapshotsAsync(token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            if (snapshots.Count > RangeResourceWindow.MaxGroups + 1)
                return RangeHostResources.Missing;

            var inputs = new List<RangeResourceWindow.Input>(snapshots.Count);
            var assigned = new HashSet<Guid>();
            foreach (var placement in directory.Placements)
            {
                if (placement.IsAssigned(_catalog.LocalNodeId) && !RangeGroupLifecycle.IsRetired(current, placement.Plan.GroupId))
                    _ = assigned.Add(placement.Plan.GroupId);
            }

            GroupResourceCounters? catalog = null;
            foreach (var snapshot in snapshots)
            {
                if (!_registry.TryGetLog(snapshot.GroupId, out var log) || log is not FollowerLog local)
                    return RangeHostResources.Missing;
                if (_registry.EntryPolicy.IsCatalogGroup(snapshot.GroupId))
                {
                    catalog = local.Resources;
                    continue;
                }

                if (!Guid.TryParseExact(snapshot.GroupId, "N", out var id) || !assigned.Contains(id) ||
                    !_registry.TryGetState(snapshot.GroupId, out var state))
                    return RangeHostResources.Missing;

                inputs.Add(new(id, snapshot, state.ReadRoute(), local.Resources));
            }

            if (catalog == null && _catalog.IsMetadataVoter(_catalog.LocalNodeId))
                return RangeHostResources.Missing;

            using var process = Process.GetCurrentProcess();
            var cpu = process.TotalProcessorTime.Ticks;
            var resident = process.WorkingSet64;
            var backed = _payloads == null ? -1 : _payloads.BackingStore?.AllocatedBackingBytes ?? 0;
            var result = _window.Capture(_clock, cpu, resident, backed, inputs, assigned.Count, _traffic, catalog);
            captured = !ReferenceEquals(result, RangeHostResources.Missing);
            return result;
        }
        catch (Exception error) when (error is InvalidOperationException or Win32Exception or NotSupportedException)
        {
            // A closing log or an unavailable process counter is not evidence of an idle host.
            return RangeHostResources.Missing;
        }
        finally
        {
            if (!captured)
                _window.Reset();
            Volatile.Write(ref _capturing, 0);
        }
    }
}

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

    internal RangeHostResources Capture(TimeProvider clock, long cpu, long resident, long backed,
        IReadOnlyList<Input> inputs, int expected, bool traffic, GroupResourceCounters? catalog = null)
    {
        if (inputs.Count > MaxGroups)
            return RangeHostResources.Missing;

        long now = clock.GetTimestamp();
        long elapsed = _cpu < 0 || now <= _time ? -1 : clock.GetElapsedTime(_time, now).Ticks;
        if (elapsed >= RangeSamplingPolicy.MaximumAge.Ticks)
            elapsed = -1;
        long consumed = elapsed > 0 && cpu >= _cpu ? cpu - _cpu : -1;
        var groups = new RangeGroupResources[inputs.Count];
        var next = new Dictionary<Guid, Previous>(inputs.Count);
        // The validated directory, rather than a missing registry, can establish zero local assignments.
        bool complete = inputs.Count == expected && elapsed > 0 && ReferenceEquals(catalog, _catalog);
        var metadata = catalog?.Drain() ?? default;
        long catalogNetwork = complete && traffic ? Add(metadata.AppendBytes, metadata.TransferBytes) : -1;
        long catalogDisk = complete ? metadata.DiskBytes : -1;
        long catalogFlush = complete ? metadata.FlushTicks : -1;
        long network = catalogNetwork;
        long transfers = 0;
        long written = catalogDisk;
        long flush = catalogFlush;
        for (int i = 0; i < inputs.Count; i++)
        {
            var input = inputs[i];
            var status = input.Status;
            var view = input.View;
            var leader = view.HasAuthority && status.HasAuthority ? status.NodeId :
                !view.HasAuthority && !status.HasAuthority && view.HasLeader && view.Known.Term == view.Term ? view.Known.NodeId : null;
            if (ReplicaReadiness.Evaluate(in status) != ReplicaReadinessVerdict.Ready || !status.HasMajorityContact ||
                !view.Served || view.Term == 0 || view.Term != status.CurrentTerm ||
                status.ObservedTerm > view.Term || view.HighestObservedTerm > view.Term)
                leader = null;

            var io = input.Counters.Drain();
            bool continuous = _prior.TryGetValue(input.Id, out var last) && ReferenceEquals(input.Counters, last.Counters) && elapsed > 0;
            long lag = leader == null ? -1 : Lag(status);
            // Elapsed since the last known caught-up sample is a conservative bound. Never infer
            // seconds from an entry count, or carry a baseline across a change of leader or term.
            long? clean = lag == 0 ? now : lag > 0 && continuous && last.Term == view.Term &&
                last.Leader == leader ? last.CaughtUp : null;
            long lagTicks = clean.HasValue ? clock.GetElapsedTime(clean.Value, now).Ticks : -1;
            if (!next.TryAdd(input.Id, new(input.Counters, leader, view.Term, clean)))
                return RangeHostResources.Missing;

            var bytes = continuous && traffic ? Add(io.AppendBytes, io.TransferBytes) : -1;
            var transfer = continuous && traffic ? io.TransferBytes : -1;
            var disk = continuous ? io.DiskBytes : -1;
            var peak = continuous ? io.FlushTicks : -1;
            var valid = bytes >= 0 && disk >= 0 && peak >= 0 && lagTicks >= 0 && last.Term == view.Term && last.Leader == leader;
            groups[i] = new(input.Id, leader, view.Term, lag, lagTicks, peak, bytes, disk, valid) { TransferBytes = transfer };
            network = Add(network, bytes);
            transfers = Add(transfers, transfer);
            written = Add(written, disk);
            flush = peak < 0 || flush < 0 ? -1 : Math.Max(flush, peak);
        }

        _time = now;
        _cpu = cpu;
        _catalog = catalog;
        _prior = next;
        Array.Sort(groups, static (a, b) => a.GroupId.CompareTo(b.GroupId));
        if (!complete)
            network = transfers = written = flush = -1;
        complete &= consumed >= 0 && resident >= 0 && backed >= 0 && network >= 0 && written >= 0 && flush >= 0;
        foreach (var group in groups)
            complete &= group.Complete;
        return new(elapsed, consumed, resident, backed, network, written, flush, groups, complete)
        {
            TransferBytes = traffic ? transfers : -1,
            CatalogNetworkBytes = catalogNetwork,
            CatalogDiskBytes = catalogDisk,
            CatalogFlushTicks = catalogFlush,
        };
    }

    private static long Lag(ReplicaStatusSnapshot status)
    {
        if (status.LastAppliedIndex > status.CommitIndex || status.CommitIndex > status.LastLogIndex ||
            status.IsLeader != status.HasAuthority ||
            (status.HasAuthority && (!status.WriteQuorumAvailable || !status.ReportsCopies ||
                status.Peers.Count != status.ReplicaCount - 1)))
            return -1;

        ulong lag = status.LastLogIndex - status.LastAppliedIndex;
        // Only the leader reports peer progress. A retained match index on a recovering slot
        // does not establish that the current replica has caught up.
        if (!status.HasAuthority)
            return long.CreateSaturating(lag);
        foreach (var peer in status.Peers)
        {
            if (peer.State != ReplicaParticipantStateNames.Of(ReplicaParticipantState.Ready))
                return -1;
            lag = Math.Max(lag, peer.LagEntries);
        }
        return long.CreateSaturating(lag);
    }

    private static long Add(long left, long right) =>
        left < 0 || right < 0 || long.MaxValue - left < right ? -1 : left + right;

    internal readonly record struct Input(Guid Id, ReplicaStatusSnapshot Status, GroupLeaderView View, GroupResourceCounters Counters);

    private readonly record struct Previous(GroupResourceCounters Counters, string? Leader, ulong Term, long? CaughtUp);
}
