using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Local logical key and resident value bytes plus encoded backing records. Excludes allocator and spare page overhead.</summary>
internal readonly record struct RangeStorageEstimate(Guid Group, Guid Range, long Entries, long ResidentBytes, long BackedBytes)
{
    internal long Started { get; init; }

    // Host-wide upper bound on the number of additions and removals during the sweep.
    // It is shared by all rows, never summed across ranges. Replacements remain visit-time samples.
    internal long MembershipChanges { get; init; }

    internal bool StableMembership => MembershipChanges == 0;

    internal bool EmptyProven => Entries == 0 && StableMembership;
}

/// <summary>Single-consumer rolling estimates. Catalog changes invalidate the sweep. Membership churn bounds count error.</summary>
internal sealed class RangeStorageSampler
{
    private const int PageSize = 64;
    private readonly NodeCache<SlotValue>.InventoryTraversal _inventory;
    private readonly TimeProvider _clock;
    private readonly int _pages;
    private readonly long[] _versions;
    private Sweep? _active;

    internal RangeStorageSampler(NodeCache<SlotValue> cache, TimeProvider clock, int pages = 1024)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(pages, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(pages, 1024);
        _inventory = cache.Inventory;
        _clock = clock;
        _pages = pages;
        _versions = new long[_inventory.PartitionCount];
    }

    internal ValueTask<RangeStorageEstimate[]?> CaptureAsync(CatalogCheckpoint current, CancellationToken token) =>
        ValueTask.FromResult(Capture(current, token));

    private RangeStorageEstimate[]? Capture(CatalogCheckpoint current, CancellationToken token)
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
            for (int i = 0; i < _versions.Length; i++)
                _versions[i] = _inventory.StorageRevision(i);
        }

        Span<StorageCell> cells = stackalloc StorageCell[PageSize];
        for (int i = 0; i < _pages && sweep.Partition < _versions.Length; i++)
        {
            token.ThrowIfCancellationRequested();
            if (!_inventory.TryReadStorage(sweep.Partition, sweep.Offset, sweep.Pages, cells, out var page))
                break;

            foreach (var cell in cells[..page.Count])
            {
                var route = sweep.Map.Lookup(cell.Hash);
                if (route.Owner != cell.Group && (!sweep.Targets.TryGetValue(route.Id, out var target) || target != cell.Group))
                    return null;

                if (!sweep.Indices.TryGetValue(route.Id, out int index))
                    continue;

                var row = sweep.Rows[index];
                sweep.Rows[index] = row with
                {
                    Entries = row.Entries + 1,
                    ResidentBytes = row.ResidentBytes + cell.Resident,
                    BackedBytes = row.BackedBytes + cell.Backed,
                };
            }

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

        long changes = 0;
        for (int i = 0; i < _versions.Length; i++)
        {
            token.ThrowIfCancellationRequested();
            long revision = _inventory.StorageRevision(i);
            if (_versions[i] < 0 || revision < _versions[i] || revision - _versions[i] > long.MaxValue - changes)
                return null;

            changes += revision - _versions[i];
        }

        for (int i = 0; i < sweep.Rows.Length; i++)
            sweep.Rows[i] = sweep.Rows[i] with { MembershipChanges = changes };

        return _clock.GetElapsedTime(sweep.Started) <= RangeSamplingPolicy.MaximumAge ? sweep.Rows : null;
    }

    private sealed class Sweep
    {
        internal readonly RangeRouteMap Map;
        internal readonly ulong Revision;
        internal readonly long Started;
        internal readonly Dictionary<Guid, int> Indices;
        internal readonly Dictionary<Guid, Guid> Targets = [];
        internal readonly RangeStorageEstimate[] Rows;
        internal int Partition;
        internal int Offset;
        internal int Pages;

        internal Sweep(RangeRouteMap map, CatalogCheckpoint current, long started)
        {
            Map = map;
            Revision = current.Revision;
            Started = started;
            Indices = new Dictionary<Guid, int>(map.Count);
            var excluded = new HashSet<Guid>();
            foreach (var overlay in current.Ranges!.Metadata.Overlays)
            {
                _ = excluded.Add(overlay.Source);
                _ = excluded.Add(overlay.Target);
                Targets[overlay.Parent] = overlay.Target;
            }

            for (int i = 0; i < map.Count; i++)
            {
                var route = map[i];
                if (!excluded.Contains(route.Owner))
                    Indices.Add(route.Id, Indices.Count);
            }

            Rows = new RangeStorageEstimate[Indices.Count];
            for (int i = 0; i < map.Count; i++)
            {
                var route = map[i];
                if (Indices.TryGetValue(route.Id, out int index))
                    Rows[index] = new RangeStorageEstimate(route.Owner, route.Id, 0, 0, 0) { Started = started };
            }
        }
    }
}
