using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.App;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Single-consumer rolling estimates. Catalog changes invalidate the sweep. Membership churn bounds count error.</summary>
internal sealed class RangeStorageSampler
{
    private readonly AcorinStorageReader _inventory;
    private readonly TimeProvider _clock;
    private readonly int _pages;
    private readonly long[] _versions;
    private Sweep? _active;

    internal RangeStorageSampler(AcorinStorageReader inventory, TimeProvider clock, int pages = 1024)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(pages, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(pages, 1024);
        _inventory = inventory;
        _clock = clock;
        _pages = pages;
        _versions = new long[_inventory.PartitionCount];
    }

    internal ValueTask<RangeStorageEstimate[]?> CaptureAsync(CatalogCheckpoint current, CancellationToken token) =>
        ValueTask.FromResult(Sample(current, token));

    private RangeStorageEstimate[]? Sample(CatalogCheckpoint current, CancellationToken token)
    {
        var sweep = _active;
        _active = null;
        token.ThrowIfCancellationRequested();
        if (current.Ranges is not { Revision: > 0 } state || state.Routes.IsDefaultOrEmpty ||
            state.Routes.Length > RangeSamplingPolicy.MaximumCardinality)
            return null;

        if (sweep == null || sweep.Map.Cluster != current.ClusterId || sweep.Map.Revision != state.Revision ||
            sweep.Revision != current.Revision || _clock.GetElapsedTime(sweep.Started) > RangeSamplingPolicy.MaximumAge)
        {
            if (!RangeRouteMap.TryCreate(current.ClusterId, state.Revision, state.Routes.AsSpan(), out var map))
                return null;

            sweep = new Sweep(map, current, _clock.GetTimestamp());
            for (var i = 0; i < _versions.Length; i++)
                _versions[i] = _inventory.StorageRevision(i);
        }

        return SamplePages(sweep, token);
    }

    private RangeStorageEstimate[]? SamplePages(Sweep sweep, CancellationToken token)
    {
        AcorinStoragePage page = default;
        for (var i = 0; i < _pages && sweep.Partition < _versions.Length; i++)
        {
            token.ThrowIfCancellationRequested();
            if (!_inventory.TryReadStorage(sweep.Partition, sweep.Offset, sweep.Pages, ref page))
                break;

            if (!sweep.Accumulate(ref page))
                return null;

            if (page.Next < 0)
            {
                sweep.Partition++;
                sweep.Offset = 0;
            }
            else
            {
                sweep.Pages = page.Pages;
                sweep.Offset = page.Next;
            }
        }

        if (sweep.Partition < _versions.Length)
        {
            _active = sweep;
            return null;
        }

        return Finish(sweep, token);
    }

    private RangeStorageEstimate[]? Finish(Sweep sweep, CancellationToken token)
    {
        long changes = 0;
        for (var i = 0; i < _versions.Length; i++)
        {
            token.ThrowIfCancellationRequested();
            var revision = _inventory.StorageRevision(i);
            if (_versions[i] < 0 || revision < _versions[i] || revision - _versions[i] > long.MaxValue - changes)
                return null;

            changes += revision - _versions[i];
        }

        for (var i = 0; i < sweep.Rows.Length; i++)
            sweep.Rows[i] = sweep.Rows[i] with { MembershipChanges = changes };

        return _clock.GetElapsedTime(sweep.Started) <= RangeSamplingPolicy.MaximumAge ? sweep.Rows : null;
    }

    private sealed class Sweep
    {
        internal Sweep(RangeRouteMap map, CatalogCheckpoint current, long started)
        {
            Map = map;
            Revision = current.Revision;
            Started = started;
            Indices = [with(map.Count)];
            HashSet<Guid> excluded = [];
            foreach (var overlay in current.Ranges!.Metadata.Overlays)
            {
                _ = excluded.Add(overlay.Source);
                _ = excluded.Add(overlay.Target);
                Targets[overlay.Parent] = overlay.Target;
            }

            for (var i = 0; i < map.Count; i++)
            {
                var route = map[i];
                if (!excluded.Contains(route.Owner))
                    Indices.Add(route.Id, Indices.Count);
            }

            Rows = new RangeStorageEstimate[Indices.Count];
            for (var i = 0; i < map.Count; i++)
            {
                var route = map[i];
                if (Indices.TryGetValue(route.Id, out var index))
                    Rows[index] = new RangeStorageEstimate(route.Owner, route.Id, 0, 0, 0) { Started = started };
            }
        }

        internal RangeRouteMap Map { get; }

        internal ulong Revision { get; }

        internal long Started { get; }

        internal Dictionary<Guid, int> Indices { get; }

        internal Dictionary<Guid, Guid> Targets { get; } = [];

        internal RangeStorageEstimate[] Rows { get; }

        internal int Partition { get; set; }

        internal int Offset { get; set; }

        internal int Pages { get; set; }

        internal bool Accumulate(ref AcorinStoragePage page)
        {
            for (var j = 0; j < page.Count; j++)
            {
                var (hash, group, resident, backed) = page[j];
                var route = Map.Lookup(hash);
                if (route.Owner != group && (!Targets.TryGetValue(route.Id, out var target) || target != group))
                    return false;

                if (!Indices.TryGetValue(route.Id, out var index))
                    continue;

                var row = Rows[index];
                Rows[index] = row with
                {
                    Entries = row.Entries + 1,
                    ResidentBytes = row.ResidentBytes + resident,
                    BackedBytes = row.BackedBytes + backed,
                };
            }

            return true;
        }
    }
}
