using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Observes the local replica registry only. No probe, election or peer request is initiated here.</summary>
internal sealed class RangeResourceSampler
{
    private readonly Func<long>? _allocatedBackingBytes;
    private readonly CatalogHostState? _catalog;
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupRegistry? _registry;
    private readonly IReplicaStatusSource? _status;
    private readonly bool _traffic;
    private readonly RangeResourceWindow _window = new();
    private int _capturing;

    internal RangeResourceSampler(
        TimeProvider clock,
        ReplicaGroupRegistry? registry,
        IReplicaStatusSource? status,
        IReplicaRpcGateway? gateway,
        Func<long>? allocatedBackingBytes,
        CatalogHostState? catalog)
    {
        _clock = clock;
        _registry = registry;
        _status = status;
        _allocatedBackingBytes = allocatedBackingBytes;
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

        var captured = false;
        try
        {
            if (_catalog?.Current is not { Ranges.Revision: > 0, Groups: { } directory, Membership: { } membership } current || !membership.Contains(_catalog.LocalNodeId))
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

            if (!TryCollect(_catalog, _registry, snapshots, assigned, inputs, out var catalog))
                return RangeHostResources.Missing;

            if (catalog == null && _catalog.IsMetadataVoter(_catalog.LocalNodeId))
                return RangeHostResources.Missing;

            using var process = Process.GetCurrentProcess();
            var cpu = process.TotalProcessorTime.Ticks;
            var resident = process.WorkingSet64;
            var backed = _allocatedBackingBytes?.Invoke() ?? -1;
            var result = _window.Capture(_clock, cpu, (resident, backed), inputs, assigned.Count, _traffic, catalog);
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

    private static bool TryCollect(
        CatalogHostState host,
        ReplicaGroupRegistry registry,
        IReadOnlyList<ReplicaStatusSnapshot> snapshots,
        HashSet<Guid> assigned,
        List<RangeResourceWindow.Input> inputs,
        out GroupResourceCounters? catalog)
    {
        catalog = null;
        for (var i = 0; i < snapshots.Count; i++)
        {
            var snapshot = snapshots[i];
            if (!registry.TryGetLog(snapshot.GroupId, out var log) || log is not FollowerLog local)
                return false;
            if (registry.EntryPolicy.IsCatalogGroup(snapshot.GroupId))
            {
                catalog = local.Resources;
                continue;
            }

            if (!Guid.TryParseExact(snapshot.GroupId, "N", out var id) || !assigned.Contains(id) || !registry.TryGetState(snapshot.GroupId, out var state))
                return false;

            // The durable log watermark may lag the live range prefix until a checkpoint.
            if (host.ReadAppliedIndex(snapshot.GroupId, snapshot.LastAppliedIndex, snapshot.CommitIndex) is not { } applied)
                return false;

            inputs.Add(new RangeResourceWindow.Input(id, snapshot with { LastAppliedIndex = applied }, state.ReadRoute(), local.Resources));
        }

        return true;
    }
}
