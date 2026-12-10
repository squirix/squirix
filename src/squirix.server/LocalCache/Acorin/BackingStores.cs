using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.ExceptionServices;
using System.Threading;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed class BackingStores : IDisposable
{
    internal const long MirrorCharge = SegmentCount * 2L * (4L << 20);

    internal const int SegmentCount = 8;

    internal static readonly (Action Enter, Action Exit) ExclusiveMaintenance = (NoMaintenance, NoMaintenance);

    private const int SegmentMask = SegmentCount - 1;
    private const long MaintenanceGrowth = 4L << 20;

    private readonly DiskStore[] _stores;
    private readonly long[]? _lastCompactedBytes;
    private readonly long[]? _lastCompactedTurns;
    private readonly ScratchSpace? _space;
    private readonly int _residentSets;
    private readonly int _segmentMask;
    private readonly long _emptySegmentBytes;
    private long _maintenanceTurn = -1;

    internal BackingStores(
        string path,
        in DiskStore.Options options,
        LargeValueCache? values,
        long? scratchBudget,
        int residentSets,
        int residentGroups)
    {
        _residentSets = residentSets;
        var segmentOptions = options;
        if (scratchBudget is { } limit)
        {
            var segmentBuckets = options.Buckets / SegmentCount;
            _emptySegmentBytes = segmentBuckets * sizeof(long);
            _segmentMask = Math.Min(residentGroups, SegmentCount) - 1;
            SegmentLifetimes = CreateLifetimes();

            _space = new ScratchSpace(Math.Max(limit, options.Buckets * sizeof(long)));
            _lastCompactedBytes = new long[SegmentCount];
            _lastCompactedTurns = new long[SegmentCount];
            segmentOptions = options with
            {
                Buckets = segmentBuckets,
                HistorySlots = 0,
                RecordCacheBytes = 0,
                FileCacheReserve = options.FileCacheReserve / SegmentCount,
            };
        }

        _stores = new DiskStore[Segmented ? SegmentCount : 1];
        var opened = 0;
        try
        {
            for (; opened < _stores.Length; opened++)
            {
                var stem = Segmented ? SegmentStem(path, opened) : path;
                var segment = new DiskStore(stem, in segmentOptions, values, _space);
                _stores[opened] = segment;
                if (_lastCompactedBytes != null && _lastCompactedTurns != null)
                {
                    _lastCompactedBytes[opened] = segment.BackingBytes;
                    _lastCompactedTurns[opened] = -1;
                }
            }
        }
        catch
        {
            while (opened > 0)
            {
                try
                {
                    _stores[--opened].Dispose();
                }
                catch (Exception error)
                {
                    Trace.TraceError($"Acorin could not close a scratch segment after a failed open: {error}");
                }
            }

            throw;
        }
    }

    internal Action? BeforeHeadPublication => Primary.BeforeHeadPublication;

    internal DiskStore Primary => _stores[0];

    internal bool Segmented => _space != null;

    internal StoreLifetime[]? SegmentLifetimes { get; }

    internal int SegmentGroupStride => _segmentMask + 1;

    internal long BackingBytes => Sum(static store => store.BackingBytes);

    internal long AppendLimit => _space?.AppendLimit ?? long.MaxValue;

    internal long AllocatedBackingBytes => _space?.Bytes ?? Primary.BackingBytes;

    internal long DeferredDeletionCount => Sum(static store => store.DeferredDeletionCount);

    internal long PressureFences => Sum(static store => store.PressureFences);

    internal long PressureTicks => Sum(static store => store.PressureTicks);

    internal long TombstoneHints => Sum(static store => store.TombstoneHints);

    internal bool NeedsCompaction
    {
        get
        {
            if (_lastCompactedBytes == null)
                return false;

            for (var i = 0; i < _stores.Length; i++)
            {
                if (!_stores[i].HasExtentFailure &&
                    _stores[i].BackingBytes - Volatile.Read(ref _lastCompactedBytes[i]) >= MaintenanceGrowth)
                    return true;
            }

            return false;
        }
    }

    internal DiskStore.SectorStatistics SectorStats
    {
        get
        {
            var total = Primary.SectorStats;
            for (var i = 1; i < _stores.Length; i++)
            {
                var stats = _stores[i].SectorStats;
                total = total with
                {
                    HeadBytes = total.HeadBytes + stats.HeadBytes,
                    OverflowReads = total.OverflowReads + stats.OverflowReads,
                    OverflowWrites = total.OverflowWrites + stats.OverflowWrites,
                    MirroredBytes = total.MirroredBytes + stats.MirroredBytes,
                };
            }

            // The shared large-value cache already reports its total through the first segment.
            return total;
        }
    }

    public void Dispose()
    {
        ExceptionDispatchInfo? failure = null;
        foreach (var store in _stores)
        {
            try
            {
                store.Dispose();
            }
            catch (Exception error)
            {
                failure ??= ExceptionDispatchInfo.Capture(error);
            }
        }

        if (SegmentLifetimes != null)
        {
            foreach (var lifetime in SegmentLifetimes)
                lifetime.Dispose();
        }

        failure?.Throw();
    }

    internal static long HeadCharge(int buckets) => SegmentCount * DiskStore.HeadCharge(buckets / SegmentCount);

    internal static string SegmentStem(string path, int segment) => path + $"-segment-{segment}";

    internal DiskStore For(ulong hash) => _stores[KeyHasher.Reduce(hash, _residentSets) & _segmentMask];

    internal StoreLifetime? LifetimeForGroup(int group) => SegmentLifetimes?[group & _segmentMask];

    internal void SetBeforeHeadPublication(Action? value)
    {
        foreach (var store in _stores)
            store.BeforeHeadPublication = value;
    }

    internal (long Data, long Index, long Hints, long Errors) Flush()
    {
        var data = 0L;
        var index = 0L;
        var hints = 0L;
        var errors = 0L;
        foreach (var store in _stores)
        {
            store.MirrorHeads();
            store.Sync();
            data += store.ValueSyncNs;
            index += store.IndexSyncNs;
            hints += store.Hints;
            errors += store.HintErrors;
        }

        return (data, index, hints, errors);
    }

    internal DiskStore.WritebackStatistics WritebackStats()
    {
        var total = Primary.WritebackStats();
        for (var i = 1; i < _stores.Length; i++)
        {
            var stats = _stores[i].WritebackStats();
            total = new DiskStore.WritebackStatistics(
                total.Limit + stats.Limit,
                total.SmallObservations + stats.SmallObservations,
                total.LargeObservations + stats.LargeObservations,
                total.Expansions + stats.Expansions,
                total.Contractions + stats.Contractions);
        }

        return total;
    }

    internal DiskStore.CompactionResult Maintain((Func<int, bool> TryEnter, Action<int> Exit) maintenance, long now, bool seekReclamation)
    {
        if (!Segmented)
            return SkipCompaction();

        var before = BackingBytes;
        var turn = ++_maintenanceTurn;
        var skipped = 0;
        var segment = -1;
        var lastPublication = default(DiskStore.CompactionResult);
        Func<bool> tryEnter = () => maintenance.TryEnter(segment);
        Action exit = () => maintenance.Exit(segment);
        while (true)
        {
            segment = SelectMaintenanceSegment(turn, skipped);
            if (segment < 0)
                return lastPublication.Published ? lastPublication with { BytesBefore = before, BytesAfter = BackingBytes } : SkipCompaction();

            _lastCompactedTurns![segment] = turn;
            var result = CompactHealthyCandidate(_stores[segment], (NoMaintenance, exit), now, tryEnter);
            if (result.Published)
            {
                Volatile.Write(ref _lastCompactedBytes![segment], result.BytesAfter);
                if (!seekReclamation || result.BytesAfter < result.BytesBefore)
                    return result with { BytesBefore = before, BytesAfter = BackingBytes };

                // Growth since the last pass can be entirely live. Try the other segments once.
                lastPublication = result;
            }

            skipped |= 1 << segment;
        }
    }

    internal DiskStore.CompactionResult CompactScratch(
        (Action Enter, Action Exit) maintenance,
        long now,
        Func<string, FileOptions, SafeFileHandle>? temporary,
        bool reconcileChanges)
    {
        if (!Segmented)
            return Primary.CompactScratch(maintenance, now, temporary, reconcileChanges);

        var before = BackingBytes;
        var examined = 0L;
        var kept = 0L;
        var pause = TimeSpan.Zero;
        var wait = TimeSpan.Zero;
        var published = false;
        var capturedBytes = before;
        Func<bool>? validate = reconcileChanges ? null : () => BackingBytes == capturedBytes;
        for (var i = 0; i < _stores.Length; i++)
        {
            var store = _stores[i];
            if (store.RetirementBusy || (store.BackingBytes == _emptySegmentBytes && store.DeferredDeletionCount == 0))
                continue;

            // A caller requiring an unchanged snapshot also observes mutations on other segments.
            capturedBytes = BackingBytes;
            var result = store.CompactScratch(maintenance, now, temporary, reconcileChanges, validate);
            if (!result.Published && !reconcileChanges && BackingBytes != capturedBytes)
                return new DiskStore.CompactionResult(before, BackingBytes, examined, kept, pause, wait, false);

            if (result.Published)
                Volatile.Write(ref _lastCompactedBytes![i], result.BytesAfter);
            temporary = null;
            examined += result.Examined;
            kept += result.Kept;
            pause += result.ExclusivePause;
            wait += result.LockWait;
            published |= result.Published;
        }

        return new DiskStore.CompactionResult(before, BackingBytes, examined, kept, pause, wait, published);
    }

    internal DiskStore.CompactionResult SkipCompaction()
    {
        var bytes = BackingBytes;
        return new DiskStore.CompactionResult(bytes, bytes, 0, 0, default, default, false);
    }

    private static DiskStore.CompactionResult CompactHealthyCandidate(
        DiskStore store, (Action Enter, Action Exit) maintenance, long now, Func<bool> tryEnter)
    {
        try
        {
            return store.CompactScratch(maintenance, now, null, true, tryEnterMaintenance: tryEnter);
        }
        catch (ScratchCapacityException error) when (error.SegmentUnavailable || store.HasExtentFailure)
        {
            return default;
        }
        catch (IOException error) when (store.HasExtentFailure && ScratchCapacityException.IsSpaceExhausted(error))
        {
            return default;
        }
    }

    private static StoreLifetime[] CreateLifetimes()
    {
        var lifetimes = new StoreLifetime[SegmentCount];
        for (var segment = 0; segment < lifetimes.Length; segment++)
            lifetimes[segment] = new StoreLifetime();
        return lifetimes;
    }

    private static void NoMaintenance()
    {
        // The caller already holds exclusive maintenance for the entire operation.
    }

    private int SelectMaintenanceSegment(long turn, int skipped)
    {
        var start = int.CreateTruncating(turn) & SegmentMask;
        var fairnessTurn = start == SegmentMask;
        var best = -1;
        var bestGrowth = long.MinValue;
        var oldestTurn = long.MaxValue;
        for (var offset = 0; offset < _stores.Length; offset++)
        {
            var index = (start + offset) & SegmentMask;
            var store = _stores[index];
            var bytes = store.BackingBytes;
            if ((skipped & (1 << index)) != 0 || store.RetirementBusy || store.HasExtentFailure || (bytes == _emptySegmentBytes && store.DeferredDeletionCount == 0))
                continue;

            var growth = bytes - Volatile.Read(ref _lastCompactedBytes![index]);
            var lastTurn = _lastCompactedTurns![index];
            var compareLastTurn = fairnessTurn && bestGrowth >= MaintenanceGrowth && growth >= MaintenanceGrowth;
            if (best >= 0 && (compareLastTurn ? lastTurn >= oldestTurn : growth <= bestGrowth))
                continue;

            best = index;
            bestGrowth = growth;
            oldestTurn = lastTurn;
        }

        return best;
    }

    private long Sum(Func<DiskStore, long> measure)
    {
        var total = 0L;
        foreach (var store in _stores)
            total += measure(store);
        return total;
    }
}
