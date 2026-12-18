using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Core;
using Squirix.Server.Logging;

namespace Squirix.Server.Acorin;

internal sealed class MemoryStore : IDisposable
{
    private const int DirectBackingReadThreshold = 64 * 1024;

    private const long MiB = 1024L * 1024;

    private const int PublishedEpoch = 1 << 30;

    private const int RecordCacheBytes = 16 * 1024 * 1024;

    private const int Ways = 32;

    [ThreadStatic]
    private static WriteTracker _fourHistory;

    private static long _nextStoreIdentity;

    [ThreadStatic]
    private static ThreadWriteTracker _threadHistory;

    [ThreadStatic]
    private static ReuseSampler _writerHistory;

    private readonly Lock _capacityGate = new();

    private readonly BackingStores _disk;
    private readonly bool _flushOnDispose;

    private readonly StoreLifetime _lifetime = new();

    private readonly long _seed;

    private readonly long _storeIdentity = Interlocked.Increment(ref _nextStoreIdentity);

    private Capacity _capacity;

    private bool _closed;

    private LargeValueTable _largeValues = new();

    private long _readConflicts;
    private ResidentIndex _residentIndex;

    internal MemoryStore(IServerLogger logger, string path, int buckets, long totalBudget, int slotSize = 4096, int historySlots = 4096, int maxSets = 1 << 20, long seed = 317)
        : this(logger, path, buckets, totalBudget, new OpenOptions(slotSize, historySlots, maxSets, seed, false))
    {
    }

    private MemoryStore(IServerLogger logger, string path, int buckets, long totalBudget, in OpenOptions options)
    {
        var (slotSize, historySlots, maxSets, hashSeed, reopenExisting, flushOnDispose, immutableRecords, scratchBudget) = options;
        _residentIndex.ImmutableRecords = immutableRecords;
        _flushOnDispose = flushOnDispose;
        StoreLayout.ValidateOptions(buckets, totalBudget, slotSize, historySlots, maxSets);
        var poolBudget = ValueAllocator.PairPool.Reserve(totalBudget);
        var pairPool = poolBudget > 0 ? new ValueAllocator.PairPool(poolBudget, false, AcquirePoolSlab, ReleasePoolSlab) : null;
        var releasedPair = pairPool == null && totalBudget >= 96 * MiB ? new ValueAllocator.ReleasedPair() : null;
        var (layoutBudget, runtimeReserve, fileReserve, fixedState, hotBudget, sets, initialSlotBytes, ramHeads) = StoreLayout.CalculateLayout(
            buckets,
            totalBudget,
            in options,
            releasedPair != null);

        _capacity.SharedCapacity = hotBudget - StoreLayout.HotCharge(sets, initialSlotBytes, immutableRecords);
        var mirrorCharge = scratchBudget != null ? BackingStores.MirrorCharge : 0;
        Memory = new Budget(layoutBudget, runtimeReserve, fileReserve, fixedState, hotBudget, sets * Ways, slotSize, scratchBudget != null ? 0 : historySlots, mirrorCharge);
        _seed = hashSeed;
        _residentIndex.ColdMasks = new ulong[sets * 2];
        _residentIndex.Entries = new Entry[sets * Ways];
        _residentIndex.Published = immutableRecords ? new byte[sets * Ways][] : null;
        _residentIndex.Tags = new byte[_residentIndex.Entries.Length];
        _residentIndex.Overflow = new byte[sets];
        _residentIndex.Epochs = new long[sets];
        _residentIndex.ObservedVersions = new int[sets];
        _residentIndex.StripeCount = StoreLayout.StripesFor(sets);
        _residentIndex.StripeShift = BitOperations.Log2(uint.CreateTruncating(_residentIndex.StripeCount));
        _residentIndex.Gates = StoreLayout.CreateBucketGroups(sets, _residentIndex.StripeCount, immutableRecords);
        _capacity.FreeBytes = StoreLayout.CreateFreeBudgets(sets, _residentIndex.StripeCount, initialSlotBytes, ref _capacity.SharedCapacity);

        _capacity.PromotionRoom = Math.Min(_capacity.SharedCapacity, Math.Min(4 * MiB, hotBudget / 3));
        _capacity.SharedCapacity -= _capacity.PromotionRoom;
        var largeValueCache = _capacity.PromotionRoom >= LargeValueCache.Charge ? new LargeValueCache() : null;
        if (largeValueCache != null)
            _capacity.PromotionRoom -= LargeValueCache.Charge;
        _residentIndex.ReadCache = immutableRecords ? ReadCache.CreateIfAffordable(_residentIndex.StripeCount, ref _capacity.SharedCapacity) : null;
        _capacity.Limits = [.. _capacity.FreeBytes];
        _capacity.BaseLimits = [.. _capacity.Limits];
        var mediumMappings = new ValueAllocator.MediumMappings();
        _residentIndex.Arenas = new ValueAllocator[_residentIndex.Gates.Length];
        var capacityReturned = ReturnAllocatorCapacity;
        for (var i = 0; i < _residentIndex.Arenas.Length; i++)
            _residentIndex.Arenas[i] = new ValueAllocator(_capacity.Limits[i], capacityReturned, i, pairPool, mediumMappings, releasedPair, immutableRecords);

        _capacity.RetainedMasks = new uint[sets];
        var diskOptions = new DiskStore.Options(buckets, historySlots, reopenExisting, ramHeads, RecordCacheBytes, fileReserve, hashSeed);
        _disk = new BackingStores(path, in diskOptions, largeValueCache, scratchBudget, sets, _residentIndex.StripeCount, logger);
        _residentIndex.GenerationLifetimes = _disk.SegmentLifetimes;
    }

    internal Action? BeforeHeadPublication
    {
        get => _disk.BeforeHeadPublication;
        set => _disk.SetBeforeHeadPublication(value);
    }

    internal Action? ColdReadCompleted { get; set; }

    internal int GroupCount => _residentIndex.Gates.Length;

    internal Action<int>? ResidentWriteLocked { get; set; }

    internal long BackingBytes => _disk.BackingBytes;

    internal Budget LayoutBudget => Memory;

    internal long ScratchAppendLimit => _disk.AppendLimit;

    internal long AllocatedBackingBytes => _disk.AllocatedBackingBytes;

    internal bool NeedsScratchCompaction => _disk.NeedsCompaction;

    internal bool HasDeferredDeletions => _disk.DeferredDeletionCount != 0;

    internal long PrefetchErrors => _disk.Primary.Prefetcher?.Errors ?? 0;

    internal long PrefetchPopulations => _disk.Primary.Prefetcher?.Populated ?? 0;

    internal (long Spill, long Data, long Index, int Dirty, long Hints, long HintErrors) LastFlush { get; private set; }

    internal int MaintenanceWaiters => _lifetime.WaitingWriteCount + ScratchMaintenance.WaitingWriters(_residentIndex.GenerationLifetimes);

    internal int MediumBlocksCreated
    {
        get
        {
            var total = 0;
            foreach (var arena in _residentIndex.Arenas)
                total = checked(total + arena.MediumBlocksCreated);

            return total;
        }
    }

    internal int PinsMade
    {
        get
        {
            var total = 0;
            foreach (var arena in _residentIndex.Arenas)
                total = checked(total + arena.PinsMade);

            return total;
        }
    }

    internal long PressureFences => _disk.PressureFences;

    internal long PressureTicks => _disk.PressureTicks;

    internal ref long PublishedLarge => ref _largeValues.PublishedLarge;

    internal long ReadConflicts => Interlocked.Read(ref _readConflicts);

    internal int Reuses
    {
        get
        {
            var total = 0;
            foreach (var arena in _residentIndex.Arenas)
                total = checked(total + arena.Reuses);

            return total;
        }
    }

    internal DiskStore.SectorStatistics SectorStats => _disk.SectorStats;

    internal long TombstoneHints => _disk.TombstoneHints;

    private long ArenaBytesForCheck
    {
        get
        {
            long total = 0;
            foreach (var arena in _residentIndex.Arenas)
                total = checked(total + arena.Committed);

            return total;
        }
    }

    private Budget Memory { get; }

    private long RecycleCharge { get; set; }

    private long RecycleHits { get; set; }

    private ref long RetainedSlack => ref _capacity.RetainedSlack;

    private long StandbyCharge { get; set; }

    /// <summary>Flushes pending data and closes the store without advancing its recovery point.</summary>
    public void Dispose()
    {
        using var compaction = _lifetime.CompactionGate.EnterScope();
        if (!TryEnterMaintenance())
        {
            _lifetime.Dispose();
            return;
        }

        try
        {
            if (_closed)
                return;

            Volatile.Write(ref _closed, true);
            try
            {
                using (_disk)
                {
                    if (_flushOnDispose)
                        FlushDirty(false);
                }
            }
            finally
            {
                Array.Clear(_largeValues.Images);
                _residentIndex.ReadCache = null;
                foreach (var arena in _residentIndex.Arenas)
                    arena.DisposeMediumBlocks();
            }
        }
        finally
        {
            _lifetime.Dispose();
            ExitMaintenance();
        }
    }

    internal static MemoryStore CreateScratch(IServerLogger logger, string path, int buckets, long totalBudget, int maxSets, long? scratchBudget = null) =>
        new(logger, path, buckets, totalBudget, new OpenOptions(4096, 4096, maxSets, 317, false, false, true, scratchBudget));

    internal static MemoryStore Reopen(IServerLogger logger, string path, int buckets, long totalBudget, int maxSets = 1 << 20) =>
        new(logger, path, buckets, totalBudget, new OpenOptions(4096, 4096, maxSets, 317, true));

    internal (long Pool, long Loan, long Committed) BudgetView()
    {
        long borrowed = 0;
        long baseline = 0;
        for (var i = 0; i < _capacity.Limits.Length; i++)
        {
            borrowed = checked(borrowed + _capacity.Limits[i]);
            baseline = checked(baseline + _capacity.BaseLimits[i]);
        }

        return (_capacity.SharedCapacity, borrowed - baseline, ArenaBytesForCheck);
    }

    internal DiskStore.CompactionResult Compact(long now, Func<string, FileOptions, SafeFileHandle>? temporary = null, bool flushResidents = true, bool reconcileChanges = false)
    {
        if (!_flushOnDispose && !flushResidents)
            return CompactScratch();

        var requested = Stopwatch.GetTimestamp();
        using var compaction = _lifetime.CompactionGate.EnterScope();
        EnterMaintenance();
        var started = Stopwatch.GetTimestamp();
        try
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            if (flushResidents)
                FlushDirty();
            var result = _disk.Segmented
                ? _disk.CompactScratch(BackingStores.ExclusiveMaintenance, now, temporary, reconcileChanges)
                : _disk.Primary.Compact(now, temporary);
            for (var i = 0; i < _residentIndex.Entries.Length; i++)
            {
                ref var slot = ref _residentIndex.Entries[i].Slot;
                if (slot is not { Present: true, HasExpiry: true } || (!flushResidents && slot.Dirty) || ResidentLookup.Deadline(this, i) > now)
                    continue;
                var set = HomeOf(ResidentLookup.Block(this, i)[..slot.KeySize]);
                ResidentWriter.Drop(this, i);
                Volatile.Write(ref _residentIndex.Epochs[set], unchecked(_residentIndex.Epochs[set] + Ways));
            }

            return result with
            {
                LockWait = Stopwatch.GetElapsedTime(requested, started),
                ExclusivePause = Stopwatch.GetElapsedTime(started),
            };
        }
        finally
        {
            ExitMaintenance();
        }

        DiskStore.CompactionResult CompactScratch()
        {
            var gate = _lifetime.CompactionGate;
            if (!gate.TryEnter())
                return _disk.SkipCompaction();

            try
            {
                return _disk.CompactScratch((EnterMaintenance, ExitMaintenance), now, temporary, reconcileChanges);
            }
            finally
            {
                gate.Exit();
            }
        }
    }

    internal (long Flush, long Checkpoint) CreateRecoveryPoint()
    {
        if (!_flushOnDispose)
            throw new InvalidOperationException("Scratch stores cannot publish recovery points.");

        var started = Stopwatch.GetTimestamp();
        EnterMaintenance();
        try
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            FlushDirty();
            var drained = Stopwatch.GetTimestamp();
            _disk.Primary.CheckpointHeads();
            return (long.CreateTruncating(Stopwatch.GetElapsedTime(started, drained).TotalNanoseconds), long.CreateTruncating(Stopwatch.GetElapsedTime(drained).TotalNanoseconds));
        }
        finally
        {
            ExitMaintenance();
        }
    }

    internal DiskStore.WritebackStatistics WritebackStats() => _disk.WritebackStats();

    internal void Flush()
    {
        EnterMaintenance();
        try
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            FlushDirty();
        }
        finally
        {
            ExitMaintenance();
        }
    }

    /// <summary>A failed capture never changes the caller's buffer before retrying.</summary>
    /// <param name="key">Exact key bytes.</param>
    /// <param name="destination">Destination for the value when it fits.</param>
    /// <param name="now">Timestamp in the same units as the stored expiry.</param>
    /// <param name="fromRam">Whether the requested value was found in resident storage.</param>
    /// <param name="preparedHash">Hash of these exact bytes with this store’s seed, if available.</param>
    /// <returns>The value size, including when the destination is too short, or -1 for a missing or expired key.</returns>
    internal int Get(ReadOnlySpan<byte> key, Span<byte> destination, long now, out bool fromRam, ulong? preparedHash = null)
    {
        var hash = preparedHash ?? KeyHasher.Compute(key, _seed);
        var home = ResidentLookup.HomeOf(this, hash);
        var publishedSize = ResidentReader.ReadPublished(this, home, hash, key, destination, now);
        if (publishedSize >= 0)
        {
            fromRam = true;
            return publishedSize;
        }

        var local = ResidentReader.ReadUnderLane(this, home, hash, key, destination, now);
        if (local.Size < 0)
            return ResidentReader.ReadUnderHomeOrBacking(this, home, hash, key, destination, now, out fromRam);
        fromRam = true;
        return ResidentReader.CompleteResidentRead(this, local, destination);
    }

    internal void Remove(ReadOnlySpan<byte> key, ulong? preparedHash = null)
    {
        var hash = preparedHash ?? KeyHasher.Compute(key, _seed);
        var set = ResidentLookup.HomeOf(this, hash);
        using var generation = OwnedRecords.ProtectBackingGeneration(this, set);
        ObjectDisposedException.ThrowIf(_closed, this);
        using (ResidentLookup.Gate(this, set).Acquire())
        {
            var spot = ResidentLookup.Locate(this, set, hash, key);
            ResidentReader.RemoveBackingRecord(this, hash, key);
            _residentIndex.ReadCache?.Forget(set, hash, key);
            if (spot.Found)
                ResidentWriter.Drop(this, spot.Index);

            Volatile.Write(ref _residentIndex.Epochs[set], unchecked(_residentIndex.Epochs[set] + Ways));
        }
    }

    internal void Set(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline = 0)
    {
        var hash = KeyHasher.Compute(key, _seed);
        var home = ResidentLookup.HomeOf(this, hash);
        if (!_residentIndex.ImmutableRecords)
        {
            if (ResidentWriter.TryOverwriteInLane(this, home, hash, key, value, deadline))
                return;
            if (value.Length is >= 262144 and < 2 * 1024 * 1024 && LargeValuePublisher.TryPublishLarge(this, home, hash, key, value, deadline))
                return;
        }

        if (ResidentWriter.TrySetInHome(this, home, hash, key, value, deadline))
            return;
        ResidentWriter.SetWithBacking(this, home, hash, key, value, deadline);
    }

    internal int TrimSparsePages(int limit)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        _lifetime.EnterReadLock();
        try
        {
            ObjectDisposedException.ThrowIf(_closed, this);
            var moved = 0;
            for (var i = 0; i < _residentIndex.Gates.Length && moved < limit; i++)
            {
                using (_residentIndex.Gates[i].Acquire())
                    moved += _residentIndex.Arenas[i].TrimSparse(Math.Min(limit - moved, 4));
            }

            return moved;
        }
        finally
        {
            _lifetime.ExitReadLock();
        }
    }

    private int HomeOf(ReadOnlySpan<byte> key) => ResidentLookup.HomeOf(this, KeyHasher.Compute(key, _seed));

    private bool AcquirePoolSlab()
    {
        lock (_capacityGate)
        {
            if (_capacity.SharedCapacity < ValueAllocator.PairPool.SlabBytes)
                return false;
            _capacity.SharedCapacity -= ValueAllocator.PairPool.SlabBytes;
            return true;
        }
    }

    private void EnterMaintenance() => ObjectDisposedException.ThrowIf(!TryEnterMaintenance(), this);

    private void ExitMaintenance()
    {
        for (var i = _residentIndex.Gates.Length - 1; i >= 0; i--)
            _residentIndex.Gates[i].Exit();
        var segments = _residentIndex.GenerationLifetimes;
        ScratchMaintenance.ExitLifetimes(segments, segments?.Length ?? 0);
        _lifetime.ExitWriteLock();
    }

    private void FlushDirty(bool populateReadCache = true)
    {
        var dirty = 0;
        var start = Stopwatch.GetTimestamp();
        for (var i = 0; i < _residentIndex.Entries.Length; i++)
        {
            if (!_residentIndex.Entries[i].Slot.Dirty)
                continue;
            ResidentWriter.Spill(this, i, ref _residentIndex.Entries[i].Slot, populateReadCache);
            dirty++;
        }

        var spill = long.CreateTruncating(Stopwatch.GetElapsedTime(start).TotalNanoseconds);

        var (data, index, hints, errors) = _disk.Flush();
        LastFlush = (spill, data, index, dirty, hints, errors);
    }

    private void ReleasePoolSlab()
    {
        lock (_capacityGate)
            _capacity.SharedCapacity += ValueAllocator.PairPool.SlabBytes;
    }

    private void ReturnAllocatorCapacity(int stripe)
    {
        using (_residentIndex.Gates[stripe].Acquire())
            CapacityLedger.ReturnCapacity(this, stripe);
    }

    private bool TryEnterMaintenance()
    {
        if (!_lifetime.TryEnterWriteLock())
            return false;
        var segments = _residentIndex.GenerationLifetimes;
        var heldSegments = 0;
        var held = 0;
        try
        {
            if (segments != null)
            {
                for (; heldSegments < segments.Length; heldSegments++)
                    ObjectDisposedException.ThrowIf(!segments[heldSegments].TryEnterWriteLock(), this);
            }

            for (; held < _residentIndex.Gates.Length; held++)
                _residentIndex.Gates[held].Enter();
        }
        catch
        {
            while (held > 0)
                _residentIndex.Gates[--held].Exit();
            ScratchMaintenance.ExitLifetimes(segments, heldSegments);
            _lifetime.ExitWriteLock();
            throw;
        }

        return true;
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly ref struct BackingRead
    {
        internal BackingRead(ReadOnlySpan<byte> key, Span<byte> destination, long now, ulong hash, int set)
        {
            Key = key;
            Destination = destination;
            Now = now;
            Hash = hash;
            Set = set;
        }

        internal Span<byte> Destination { get; }

        internal ulong Hash { get; }

        internal ReadOnlySpan<byte> Key { get; }

        internal long Now { get; }

        internal int Set { get; }
    }

    [StructLayout(LayoutKind.Auto)]
    private struct Capacity
    {
        internal long[] BaseLimits;

        internal long[] FreeBytes;
        internal long[] Limits;

        internal long PromotionRoom;

        internal uint[] RetainedMasks;

        internal long RetainedSlack;

        internal long SharedCapacity;
    }

    [StructLayout(LayoutKind.Auto)]
    private struct Entry
    {
        internal ValueAllocator.Region Region;
        internal Slot Slot;
    }

    [StructLayout(LayoutKind.Auto)]
    private struct LargeValueTable
    {
        internal byte[] Consecutive = new byte[512];
        internal ReadImage?[] Images = new ReadImage?[512];

        internal ulong[] LastHash = new ulong[512];

        internal int[] Preparing = new int[7];

        internal Publication?[] Publications = new Publication?[512];

        internal long PublishedLarge;

        internal ValueAllocator.ReadGroup?[] Recycled = new ValueAllocator.ReadGroup?[32];

        internal ValueAllocator.ReadGroup?[] Standby = new ValueAllocator.ReadGroup?[7];

        public LargeValueTable()
        {
        }
    }

    private readonly struct Location
    {
        internal Location(int index, bool found)
        {
            Index = index;
            Found = found;
        }

        internal bool Found { get; }

        internal int Index { get; }
    }

    /// <summary>All candidates belong to the home stripe, including in a partially filled last row.</summary>
    [StructLayout(LayoutKind.Auto)]
    private struct OverflowProbe
    {
        private readonly int _end;
        private readonly int _home;

        private readonly int _stride;

        private int _current;

        private int _remaining;

        internal OverflowProbe(int home, ulong hash, int sets, int stride)
        {
            _home = home;
            _stride = stride;
            var first = home & (stride - 1);
            var count = 1 + ((sets - 1 - first) >> BitOperations.Log2(uint.CreateTruncating(stride)));
            _end = first + (count * stride);
            _remaining = Math.Min(8, count - 1);
            var offset = 1 + int.CreateTruncating(((hash >> 32) * uint.CreateTruncating(count - 1)) >> 32);
            _current = home + (offset * stride);
            if (_current >= _end)
                _current -= _end - first;
        }

        internal bool Next(out int bucket)
        {
            bucket = _current;
            if (_remaining == 0)
                return false;
            _remaining--;
            _current += _stride;
            if (_current >= _end)
                _current = _home & (_stride - 1);
            if (_current != _home)
                return true;
            _current += _stride;
            if (_current >= _end)
                _current = _home & (_stride - 1);

            return true;
        }
    }

    /// <summary>Two complete return intervals reduce sensitivity to which end of a pass contains the sampled key.</summary>
    [StructLayout(LayoutKind.Auto)]
    private struct ReuseSampler
    {
        private const int SampleByteBudget = 2 * (6 << 20);

        private long _bytes;

        private int _confidence;

        private long _owner;

        private ulong _reference;

        private int _returnsNeeded;

        internal bool ReusesSoon(long store, ulong hash, int size)
        {
            if (_owner != store)
            {
                this = default;
                _owner = store;
                _confidence = 4;
            }

            if (_returnsNeeded == 0)
            {
                _reference = hash;
                _bytes = 0;
                _returnsNeeded = 2;
                return _confidence >= 4;
            }

            _bytes += size;
            if (hash == _reference)
                _returnsNeeded--;
            if (_returnsNeeded != 0 && _bytes < SampleByteBudget)
                return _confidence >= 4;
            var reused = _returnsNeeded == 0 && _bytes <= SampleByteBudget;
            _confidence = Math.Clamp(_confidence + (reused ? 1 : -1), 0, 7);
            _returnsNeeded = 0;
            return _confidence >= 4;
        }
    }

    [StructLayout(LayoutKind.Auto)]
    private struct ResidentIndex
    {
        internal ValueAllocator[] Arenas;

        internal ulong[] ColdMasks;
        internal ReadCache? ReadCache;

        internal Entry[] Entries;

        internal long[] Epochs;

        internal BucketGroup[] Gates;

        internal StoreLifetime[]? GenerationLifetimes;

        internal int[] ObservedVersions;
        internal byte[]?[]? Published;

        internal byte[] Overflow;
        internal int StripeCount;

        internal int StripeShift;
        internal bool ImmutableRecords;

        internal byte[] Tags;
    }

    [StructLayout(LayoutKind.Auto)]
    private struct Slot
    {
        private const uint DirtyBit = 1u << 30;
        private const uint HighBit = 1u << 31;

        private uint _key;

        private uint _value;

        internal bool Dirty
        {
            readonly get => (_value & DirtyBit) != 0;
            set => _value = value ? _value | DirtyBit : _value & ~DirtyBit;
        }

        internal bool HasExpiry
        {
            readonly get => (_key & HighBit) != 0;
            set => _key = value ? _key | HighBit : _key & ~HighBit;
        }

        internal int KeySize
        {
            readonly get => int.CreateTruncating(_key & ~HighBit);
            set => _key = (_key & HighBit) | uint.CreateTruncating(value);
        }

        internal readonly int Length => ValueOffset + Size;

        internal bool Present
        {
            readonly get => (_value & HighBit) != 0;
            set => _value = value ? _value | HighBit : _value & ~HighBit;
        }

        internal int Size
        {
            readonly get => int.CreateTruncating(_value & (DirtyBit - 1));
            set => _value = (_value & ~(DirtyBit - 1)) | uint.CreateTruncating(value);
        }

        internal readonly int ValueOffset => KeySize + (HasExpiry ? 8 : 0);
    }

    [StructLayout(LayoutKind.Auto)]
    private struct ThreadWriteTracker
    {
        internal int PreferredWriteLane { get; set; }

        internal ulong PreviousInsertHash { get; set; }

        internal long ReadOwner { get; set; }

        internal bool ReadPreviousInsert { get; set; }

        internal int RecentReadBytes { get; set; }

        internal int UntilSample { get; set; }
    }

    private struct WriteTracker
    {
        private const int Horizon = 6 << 20;

        private long _bytesSinceReference;

        private ulong _reference;

        private long _store;

        private int _confidence;

        private bool _tracking;

        internal bool ReusesSoon(long owner, ulong hash, int size, int horizon = Horizon, int initialConfidence = 0)
        {
            if (_store != owner)
            {
                this = default;
                _store = owner;
                _confidence = initialConfidence;
            }

            if (!_tracking)
            {
                _reference = hash;
                _bytesSinceReference = 0;
                _tracking = true;
                return _confidence >= 4;
            }

            _bytesSinceReference += size;
            var returned = _reference == hash && _bytesSinceReference <= horizon;
            if (!returned && _bytesSinceReference < horizon)
                return _confidence >= 4;
            _confidence = Math.Clamp(_confidence + (returned ? 1 : -1), 0, 7);
            _tracking = false;
            return _confidence >= 4;
        }
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Budget(
        long Total,
        long RuntimeReserve,
        long FileCacheReserve,
        long FixedState,
        long HotCapacityCharge,
        int Slots,
        int SlotSize,
        int HistorySlots,
        long ScratchMirrorBytes);

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct OpenOptions(int SlotSize, int HistorySlots, int MaxSets, long Seed, bool ReopenExisting, bool FlushOnDispose = true, bool ImmutableRecords = false, long? ScratchBudget = null);

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct ResidentRead(int Size, int Offset, ValueAllocator.ReadGroup? Group)
    {
        internal static ResidentRead Miss => new(-1, 0, null);
    }

    internal static class ScratchMaintenance
    {
        private const int PhaseWaitMilliseconds = 2;

        internal static DiskStore.CompactionResult Run(MemoryStore owner, long now, bool seekReclamation = false)
        {
            var gate = owner._lifetime.CompactionGate;
            if (!gate.TryEnter())
                return owner._disk.SkipCompaction();
            try
            {
                return owner._disk.Maintain((segment => TryEnter(owner, segment), segment => Exit(owner, segment)), now, seekReclamation);
            }
            finally
            {
                gate.Exit();
            }
        }

        internal static DiskStore Segment(MemoryStore owner, ulong hash) => owner._disk.For(hash);

        internal static void ExitLifetimes(StoreLifetime[]? segments, int held)
        {
            while (held > 0)
                segments![--held].ExitWriteLock();
        }

        internal static int WaitingWriters(StoreLifetime[]? segments)
        {
            var waiting = 0;
            if (segments != null)
            {
                foreach (var segment in segments)
                    waiting += segment.WaitingWriteCount;
            }

            return waiting;
        }

        private static bool TryEnter(MemoryStore owner, int segment)
        {
            var lifetime = owner._residentIndex.GenerationLifetimes![segment];
            var started = Stopwatch.GetTimestamp();

            // Briefly queue behind active readers on this segment to prevent reader barging.
            if (!lifetime.TryEnterWriteLock(PhaseWaitMilliseconds))
                return false;

            var gates = owner._residentIndex.Gates;
            var stride = owner._disk.SegmentGroupStride;
            var next = segment;
            try
            {
                for (; next < gates.Length; next += stride)
                {
                    var elapsed = int.CreateTruncating(Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                    var remaining = Math.Max(0, PhaseWaitMilliseconds - elapsed);
                    if (!gates[next].SingleGate!.TryEnter(remaining))
                        return false;
                }

                return true;
            }
            finally
            {
                if (next < gates.Length)
                    Exit(owner, segment, next);
            }
        }

        private static void Exit(MemoryStore owner, int segment) => Exit(owner, segment, owner._residentIndex.Gates.Length);

        private static void Exit(MemoryStore owner, int segment, int end)
        {
            var stride = owner._disk.SegmentGroupStride;
            var last = end - 1;
            var group = last - ((last - segment) & (stride - 1));
            for (; group >= segment; group -= stride)
                owner._residentIndex.Gates[group].Exit();
            owner._residentIndex.GenerationLifetimes![segment].ExitWriteLock();
        }
    }

    private sealed record ReadImage(ulong Hash, long Epoch, long Expiry, int KeyLength, int Offset, byte[] Data);

    /// <summary>Reads and writes records whose published buffers can be held by callers.</summary>
    internal static class OwnedRecords
    {
        internal static Lock? GroupLock(MemoryStore owner, int group) => owner._residentIndex.Gates[group].SingleGate;

        internal static GenerationRead ProtectBackingGeneration(MemoryStore owner, int home)
        {
            // Publication takes the generation lifetime before its resident groups.
            // A group holder already pins that generation and must not enter its lifetime.
            if (ResidentLookup.Gate(owner, home).SingleGate is { IsHeldByCurrentThread: true })
                return default;

            var lifetime = owner._disk.LifetimeForGroup(home) ?? owner._lifetime;
            lifetime.EnterReadLock();
            return new GenerationRead(lifetime);
        }

        internal static ulong Hash(MemoryStore owner, ReadOnlySpan<byte> key) => KeyHasher.Compute(key, owner._seed);

        internal static int GroupFor(MemoryStore owner, ReadOnlySpan<byte> key) => GroupFor(owner, Hash(owner, key));

        internal static int GroupFor(MemoryStore owner, ulong hash) =>
            ResidentLookup.HomeOf(owner, hash) & (owner._residentIndex.StripeCount - 1);

        internal static void Set(MemoryStore owner, ReadOnlySpan<byte> key, ReadOnlySpan<byte> header, ReadOnlySpan<byte> value, ulong? preparedHash = null)
        {
            var hash = preparedHash ?? KeyHasher.Compute(key, owner._seed);
            var home = ResidentLookup.HomeOf(owner, hash);
            if (ResidentWriter.TrySetInHome(owner, home, hash, key, value, 0, header))
                return;

            // The backing store's append path consumes contiguous records.
            var length = checked(header.Length + value.Length);
            var buffer = ArrayPool<byte>.Shared.Rent(length);
            try
            {
                var record = buffer.AsSpan(0, length);
                header.CopyTo(record);
                value.CopyTo(record[header.Length..]);
                ResidentWriter.SetWithBacking(owner, home, hash, key, record, 0);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }

        internal static ArraySegment<byte> Read(MemoryStore owner, ReadOnlySpan<byte> key, long now, ulong? preparedHash = null, ValueReadBuffer? destination = null)
        {
            var hash = preparedHash ?? Hash(owner, key);
            var home = ResidentLookup.HomeOf(owner, hash);
            var tag = ResidentLookup.Tag(hash);
            if (owner._residentIndex.Published is { } published)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref owner._closed), owner);
                var hit = ReadPublished(owner, published, home, tag, key, now);
                if (hit.Array != null)
                    return hit;
            }

            var resident = ReadResident(owner, home, hash, key, now, destination);
            if (resident.Array != null)
                return resident;
            var backing = ReadBacking(owner, key, now, hash);
            return backing == null ? default : new ArraySegment<byte>(backing);
        }

        internal static bool TryReadPrefix(MemoryStore owner, ReadOnlySpan<byte> key, Span<byte> prefix, ulong? preparedHash = null)
        {
            var hash = preparedHash ?? Hash(owner, key);
            var home = ResidentLookup.HomeOf(owner, hash);
            var tag = ResidentLookup.Tag(hash);
            if (owner._residentIndex.Published is { } published)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref owner._closed), owner);
                var hit = ReadPublished(owner, published, home, tag, key, long.MinValue);
                if (hit.Array != null)
                    return CopyPrefix(hit.AsSpan(), prefix);
            }

            var gate = ResidentLookup.Gate(owner, home);
            if (gate.SingleGate is { IsHeldByCurrentThread: true })
                return ReadPrefixLocked(owner, home, hash, key, prefix);

            var lane = gate.Lane(((home >> owner._residentIndex.StripeShift) << 2) | (tag & 3));
            lock (lane.Gate)
            {
                ObjectDisposedException.ThrowIf(owner._closed, owner);
                var index = ResidentLookup.FindKey(owner, home, tag, key, out var bytes);
                if (index >= 0)
                {
                    lane.Wait(index);
                    var slot = owner._residentIndex.Entries[index].Slot;
                    return CopyPrefix(bytes.Slice(slot.ValueOffset, slot.Size), prefix);
                }
            }

            using var generation = ProtectBackingGeneration(owner, home);
            var disk = owner._disk.For(hash);
            long head;
            using (gate.Acquire())
            {
                // The fast probe only covers the home bucket. Overflow entries share its stripe.
                if (TryReadPrefixInGroup(owner, home, hash, key, prefix, out var matched))
                    return matched;

                if (disk.HasNoBackingRecord(hash))
                    return false;
                head = disk.CaptureHead(hash);
            }

            return disk.TryReadCapturedPrefix(key, prefix, hash, head);
        }

        private static bool ReadPrefixLocked(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, Span<byte> prefix)
        {
            var disk = owner._disk.For(hash);
            return TryReadPrefixInGroup(owner, home, hash, key, prefix, out var matched)
                ? matched
                : !disk.HasNoBackingRecord(hash) &&
                    disk.TryReadCapturedPrefix(key, prefix, hash, disk.CaptureHead(hash));
        }

        private static bool TryReadPrefixInGroup(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, Span<byte> prefix, out bool matched)
        {
            ObjectDisposedException.ThrowIf(owner._closed, owner);
            var index = ResidentLookup.FindExisting(owner, home, hash, key, out var bytes);
            if (index < 0)
            {
                var copy = owner._residentIndex.ReadCache?.Find(home, hash, key) ?? default;
                matched = copy.Array != null && CopyPrefix(copy.AsSpan(), prefix);
                return copy.Array != null;
            }

            var slot = owner._residentIndex.Entries[index].Slot;
            matched = CopyPrefix(bytes.Slice(slot.ValueOffset, slot.Size), prefix);
            return true;
        }

        private static bool CopyPrefix(ReadOnlySpan<byte> source, Span<byte> prefix)
        {
            if (source.Length < prefix.Length)
                return false;
            source[..prefix.Length].CopyTo(prefix);
            return true;
        }

        private static byte[] Copy(ReadOnlySpan<byte> source)
        {
            var owned = GC.AllocateUninitializedArray<byte>(source.Length);
            source.CopyTo(owned);
            return owned;
        }

        private static ArraySegment<byte> LookupPublished(byte[] buffer, ReadOnlySpan<byte> key, long now)
        {
            var keySize = BinaryPrimitives.ReadInt32LittleEndian(buffer);
            if ((keySize & int.MaxValue) != key.Length || !key.SequenceEqual(buffer.AsSpan(sizeof(int), key.Length)))
                return default;
            var valueOffset = sizeof(int) + key.Length;
            if (keySize >= 0)
                return new ArraySegment<byte>(buffer, valueOffset, buffer.Length - valueOffset);
            if (BinaryPrimitives.ReadInt64LittleEndian(buffer.AsSpan(valueOffset)) <= now)
                return default;
            valueOffset += sizeof(long);
            return new ArraySegment<byte>(buffer, valueOffset, buffer.Length - valueOffset);
        }

        private static ArraySegment<byte> ReadPublished(MemoryStore owner, byte[]?[] published, int home, byte tag, ReadOnlySpan<byte> key, long now)
        {
            var first = home * Ways;
            var remaining = owner._residentIndex.Tags.AsSpan(first, Ways);
            while (!remaining.IsEmpty)
            {
                var match = remaining.IndexOf(tag);
                if (match < 0)
                    break;
                var index = first + Ways - remaining.Length + match;
                remaining = remaining[(match + 1)..];
                var record = Volatile.Read(ref published[index]);
                if (record is not { Length: > 0 })
                    continue;

                var hit = LookupPublished(record, key, now);
                if (hit.Array != null)
                    return hit;
            }

            // A miss can race a publication. The regular lookup rechecks under the lane lock.
            return default;
        }

        private static ArraySegment<byte> ReadResident(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, long now, ValueReadBuffer? destination)
        {
            var tag = ResidentLookup.Tag(hash);
            var lane = ResidentLookup.Gate(owner, home).Lane(((home >> owner._residentIndex.StripeShift) << 2) | (tag & 3));
            lock (lane.Gate)
            {
                ObjectDisposedException.ThrowIf(owner._closed, owner);
                var index = ResidentLookup.FindKey(owner, home, tag, key, out var bytes);
                if (index < 0)
                    return owner._residentIndex.ReadCache?.Find(home, hash, key) ?? default;

                lane.Wait(index);
                ref var entry = ref owner._residentIndex.Entries[index];
                var slot = entry.Slot;
                if (slot.HasExpiry && ResidentLookup.Deadline(owner, index) <= now)
                    return default;
                if (owner._residentIndex.Published is not { } published)
                    return new ArraySegment<byte>(Copy(bytes.Slice(slot.ValueOffset, slot.Size)));

                // Null means unread, an empty array marks a private record copied once.
                // A second read or an owning reader publishes an immutable snapshot.
                if (destination != null && published[index] == null && slot.Size <= ValueReadBuffer.Limit)
                {
                    var copy = destination.Copy(bytes.Slice(slot.ValueOffset, slot.Size));
                    Volatile.Write(ref published[index], []);
                    return copy;
                }

                var record = ResidentLookup.Arena(owner, index).GetSharedBytes(entry.Region, slot.ValueOffset, slot.Size);
                if (published[index] is not { Length: > 0 } && entry.Region.Length != 0)
                {
                    BinaryPrimitives.WriteInt32LittleEndian(record.Array, slot.HasExpiry ? slot.KeySize | int.MinValue : slot.KeySize);
                    Volatile.Write(ref published[index], record.Array);
                }

                return record;
            }
        }

        private static byte[]? ReadBacking(MemoryStore owner, ReadOnlySpan<byte> key, long now, ulong hash)
        {
            var expected = owner.Get(key, [], now, out _, hash);
            while (expected >= 0)
            {
                var bytes = GC.AllocateUninitializedArray<byte>(expected);
                var length = owner.Get(key, bytes, now, out _, hash);
                if (length < 0)
                    return null;
                if (length <= bytes.Length)
                    return length == bytes.Length ? bytes : Copy(bytes.AsSpan(0, length));

                // The previous lookup only sized the buffer. A growing record needs another complete read.
                expected = length;
            }

            return null;
        }

        internal readonly struct GenerationRead : IDisposable
        {
            private readonly StoreLifetime? _lifetime;

            internal GenerationRead(StoreLifetime lifetime)
            {
                _lifetime = lifetime;
            }

            public void Dispose() => _lifetime?.ExitReadLock();
        }
    }

    private static class BackingReader
    {
        internal static int ReadFromBacking(MemoryStore owner, in BackingRead request, long head, long epoch, out bool fromRam)
        {
            fromRam = false;
            return request.Destination.Length >= DirectBackingReadThreshold && !request.Key.Overlaps(request.Destination)
                ? ReadDirect(owner, in request, head, epoch)
                : ReadStaged(owner, in request, head, epoch, out fromRam);
        }

        internal static void PromoteBackingRead(MemoryStore owner, in BackingRead request, scoped ReadOnlySpan<byte> value, long expiry)
        {
            var set = request.Set;
            var hash = request.Hash;
            if (!AdmitRead(owner, set, hash))
                return;
            var spot = ResidentLookup.LocateVacancy(owner, set, hash);
            var target = PromotionSlot(owner, set, spot.Index, request.Key.Length, value.Length, expiry);
            if (target < 0)
            {
                if (expiry == 0)
                    owner._residentIndex.ReadCache?.Remember(set, hash, request.Key, value);
                return;
            }

            ResidentWriter.Install(owner, (set, target, hash, false), request.Key, value, expiry, false);
        }

        private static bool AdmitRead(MemoryStore owner, int home, ulong hash)
        {
            var index = home * 2;
            var bits = (1UL << int.CreateTruncating(hash >> 32)) | (1UL << int.CreateTruncating(hash >> 44));
            var current = owner._residentIndex.ColdMasks[index];
            if ((current & bits) == bits || (owner._residentIndex.ColdMasks[index + 1] & bits) == bits)
                return true;
            if (BitOperations.PopCount(current) >= 12)
            {
                owner._residentIndex.ColdMasks[index + 1] = current;
                current = 0;
            }

            owner._residentIndex.ColdMasks[index] = current | bits;
            return false;
        }

        private static int PromotionSlot(MemoryStore owner, int home, int preferred, int keyLength, int size, long expiry)
        {
            if (!owner._residentIndex.Entries[preferred].Slot.Dirty && CapacityLedger.Fits(owner, home, preferred, keyLength, size, expiry, true))
                return preferred;
            var need = long.CreateTruncating(keyLength) + size + (expiry == 0 ? 0 : 8);
            int first = home * Ways, start = int.CreateTruncating(owner._residentIndex.Epochs[home] & (Ways - 1));
            for (var i = 0; i < Ways; i++)
            {
                var slot = first + ((start + i) & (Ways - 1));
                if (owner._residentIndex.Entries[slot].Slot.Present && !owner._residentIndex.Entries[slot].Slot.Dirty && owner._residentIndex.Entries[slot].Region.Length >= need)
                    return slot;
            }

            return -1;
        }

        private static int ReadAfterBackingConflict(MemoryStore owner, in BackingRead request, out bool fromRam)
        {
            _ = Interlocked.Increment(ref owner._readConflicts);
            var index = ResidentLookup.FindExisting(owner, request.Set, request.Hash, request.Key, out _);
            if (index < 0)
            {
                fromRam = false;
                return ResidentReader.ReadLocked(owner, request.Set, request.Hash, request.Key, request.Destination, request.Now);
            }

            var size = ResidentReader.ReadHot(owner, request.Set, index, request.Hash, request.Key, request.Destination, request.Now);
            fromRam = size >= 0;
            return size;
        }

        private static int ReadDirect(MemoryStore owner, in BackingRead request, long head, long captured)
        {
            var length = owner._disk.For(request.Hash).ReadCaptured(request.Key, request.Destination, request.Now, request.Hash, head, out var deadline);
            owner.ColdReadCompleted?.Invoke();
            using var hold = ResidentLookup.Gate(owner, request.Set).Acquire();
            if (owner._residentIndex.Epochs[request.Set] != captured)
                return length;
            if (length < 0)
                ResidentReader.ExpireCold(owner, request.Set, request.Hash, request.Key, deadline, request.Now);
            else if (length <= request.Destination.Length)
                PromoteBackingRead(owner, in request, request.Destination[..length], deadline);
            return length;
        }

        private static int ReadStaged(MemoryStore owner, in BackingRead request, long head, long captured, out bool fromRam)
        {
            var destination = request.Destination;
            var capacity = Math.Min(destination.Length, DirectBackingReadThreshold);
            var rented = capacity <= 4096 ? null : ArrayPool<byte>.Shared.Rent(capacity);
            try
            {
                var staged = rented == null ? stackalloc byte[capacity] : rented.AsSpan(0, capacity);
                var size = owner._disk.For(request.Hash).ReadCaptured(request.Key, staged, request.Now, request.Hash, head, out var expiry);
                owner.ColdReadCompleted?.Invoke();
                using (ResidentLookup.Gate(owner, request.Set).Acquire())
                {
                    if (owner._residentIndex.Epochs[request.Set] != captured)
                        return ReadAfterBackingConflict(owner, in request, out fromRam);
                    fromRam = false;
                    if (size < 0)
                    {
                        ResidentReader.ExpireCold(owner, request.Set, request.Hash, request.Key, expiry, request.Now);
                        return -1;
                    }

                    if (size > destination.Length)
                        return size;

                    // Bound rented memory when the caller passes a large overlapping destination.
                    if (size > staged.Length)
                        return ResidentReader.ReadLocked(owner, request.Set, request.Hash, request.Key, destination, request.Now);
                    PromoteBackingRead(owner, in request, staged[..size], expiry);
                }

                staged[..size].CopyTo(destination);
                return size;
            }
            finally
            {
                if (rented != null)
                    ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private static class LargeValuePublisher
    {
        internal static void ConsiderPromotion(MemoryStore owner, int set, int index, ulong hash)
        {
            if (--_threadHistory.UntilSample > 0)
                return;
            _threadHistory.UntilSample = 16 + int.CreateTruncating((hash >> 33) & 31);
            var lane = ResidentLookup.ImageLane(owner, set, hash);
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            if ((slot.Size > 1024 && slot.Size != 4096) || slot.KeySize > 64)
                return;
            if (owner._largeValues.LastHash[lane] != hash)
            {
                owner._largeValues.LastHash[lane] = hash;
                owner._largeValues.Consecutive[lane] = 1;
                return;
            }

            if (++owner._largeValues.Consecutive[lane] < 8)
                return;
            owner._largeValues.Consecutive[lane] = 0;
            if (slot.Size == 4096)
            {
                var pair = owner._largeValues.Publications[lane];
                if (pair == null)
                {
                    pair = new Publication();
                    Volatile.Write(ref owner._largeValues.Publications[lane], pair);
                }

                Publish(owner, pair, set, index, hash);
                return;
            }

            var epoch = owner._residentIndex.Epochs[set];
            var record = ResidentLookup.Block(owner, index);
            var current = owner._largeValues.Images[lane];
            if (current is { } && current.Epoch == epoch && current.Hash == hash && current.KeyLength == slot.KeySize &&
                record[..slot.KeySize].SequenceEqual(current.Data.AsSpan(0, slot.KeySize)))
                return;

            if ((Volatile.Read(ref owner._residentIndex.ObservedVersions[set]) & PublishedEpoch) == 0)
                _ = Interlocked.Or(ref owner._residentIndex.ObservedVersions[set], PublishedEpoch);
            var data = GC.AllocateUninitializedArray<byte>(record.Length);
            record.CopyTo(data);
            var image = new ReadImage(hash, epoch, ResidentLookup.Deadline(owner, index), slot.KeySize, slot.ValueOffset, data);
            Volatile.Write(ref owner._largeValues.Images[lane], image);
        }

        internal static void Publish(MemoryStore owner, Publication pair, int set, int index, ulong hash)
        {
            if ((Volatile.Read(ref owner._residentIndex.ObservedVersions[set]) & PublishedEpoch) == 0)
                _ = Interlocked.Or(ref owner._residentIndex.ObservedVersions[set], PublishedEpoch);
            var target = ReferenceEquals(pair.Current, pair.A) ? pair.B : pair.A;
            if (Volatile.Read(ref target.Readers) != 0)
                return;
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            var block = ResidentLookup.Block(owner, index);
            block[..slot.KeySize].CopyTo(target.Bytes);
            block[slot.ValueOffset..].CopyTo(target.Bytes.AsSpan(slot.KeySize));
            target.Length = slot.KeySize;
            target.Hash = hash;
            target.Expiry = ResidentLookup.Deadline(owner, index);
            target.Epoch = owner._residentIndex.Epochs[set];
            Volatile.Write(ref pair.Current, target);
        }

        /// <summary>All accesses to the idle list are serialized by capacityGate.</summary>
        /// <param name="owner">MemoryStore holding the recycled buffers.</param>
        /// <param name="needed">Target shared capacity, in bytes.</param>
        internal static void ReleaseRecycled(MemoryStore owner, long needed)
        {
            for (var i = 0; i < owner._largeValues.Recycled.Length && owner._capacity.SharedCapacity < needed; i++)
            {
                if (owner._largeValues.Recycled[i] is not { } entry)
                    continue;
                owner._largeValues.Recycled[i] = null;
                owner.RecycleCharge -= entry.Bytes.Length;
                owner._capacity.SharedCapacity += entry.Bytes.Length;
            }
        }

        internal static bool TryFillOutsideGate(MemoryStore owner, int home, int target, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline)
        {
            var stripe = home & (owner._residentIndex.StripeCount - 1);
            var arena = owner._residentIndex.Arenas[stripe];
            var prefix = key.Length + (deadline == 0 ? 0 : 8);
            var length = prefix + value.Length;
            var capacity = Math.Min(CapacityLedger.Available(owner, home, target), (length + 511) & ~511);
            if (!arena.CanAllocate(capacity, owner._capacity.Limits[stripe], default))
                capacity = length;
            var reserved = arena.Allocate(capacity);
            owner._capacity.FreeBytes[stripe] -= capacity;
            var published = false;
            try
            {
                FillOutsideGate(owner, home, arena, reserved, key, value, deadline);

                ObjectDisposedException.ThrowIf(owner._closed, owner);
                if (ResidentLookup.FindExisting(owner, home, hash, key, out _) >= 0)
                    return false;
                if (owner._residentIndex.Entries[target].Slot.Present)
                {
                    var empty = owner._residentIndex.Tags.AsSpan(home * Ways, Ways).IndexOf(byte.MinValue);
                    if (empty < 0)
                        return false;
                    target = (home * Ways) + empty;
                }

                owner._residentIndex.Entries[target].Region = reserved;
                owner._residentIndex.Tags[target] = ResidentLookup.Tag(hash);
                owner._residentIndex.Entries[target].Slot = new Slot { KeySize = key.Length, Size = value.Length, HasExpiry = deadline != 0, Dirty = true, Present = true };
                Volatile.Write(
                    ref owner._residentIndex.Epochs[home],
                    unchecked(((owner._residentIndex.Epochs[home] & ~(Ways - 1L)) + Ways) | uint.CreateTruncating((target + 1) & (Ways - 1))));
                _threadHistory.PreviousInsertHash = hash;
                _threadHistory.ReadPreviousInsert = false;
                published = true;
                return true;
            }
            finally
            {
                if (!published)
                {
                    arena.Release(reserved);
                    owner._capacity.FreeBytes[stripe] += capacity;
                    CapacityLedger.ReturnCapacity(owner, stripe);
                }
            }
        }

        internal static bool TryPublishLarge(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline)
        {
            var offset = key.Length + (deadline != 0 ? 8L : 0);
            var required = offset + value.Length;
            if (required > 2 * 1024 * 1024)
                return false;
            var capacity = int.CreateTruncating((required + 511) & ~511L);
            using (ResidentLookup.Gate(owner, home).Acquire())
            {
                ObjectDisposedException.ThrowIf(owner._closed, owner);
                var index = ResidentLookup.FindExisting(owner, home, hash, key, out _);
                if (index < 0 || owner._residentIndex.Entries[index].Region.Length < 262144 ||
                    ResidentLookup.Arena(owner, index).ReadGroupOf(owner._residentIndex.Entries[index].Region) == null)
                    return false;
            }

            var lane = ReserveStandbyLane(owner, required, capacity, false);
            if (lane < 0)
                lane = ReserveStandbyLane(owner, required, capacity, true);
            if (lane < 0)
                return false;
            _threadHistory.PreferredWriteLane = lane;
            try
            {
                var next = PrepareStandby(owner, lane, required, capacity);
                if (next == null)
                    return false;
                var target = next.Bytes.AsSpan();
                key.CopyTo(target);
                if (deadline != 0)
                    BinaryPrimitives.WriteInt64LittleEndian(target[key.Length..], deadline);
                CacheBypassCopy.Write(value, target.Slice(int.CreateTruncating(offset), value.Length), deadline != 0);
                return CommitStandby(owner, home, hash, key, value.Length, deadline, (lane, next));
            }
            finally
            {
                Volatile.Write(ref owner._largeValues.Preparing[lane], 0);
            }
        }

        private static bool CommitStandby(
            MemoryStore owner,
            int home,
            ulong hash,
            ReadOnlySpan<byte> key,
            int size,
            long deadline,
            (int Lane, ValueAllocator.ReadGroup Next) replacement)
        {
            var (lane, next) = replacement;
            using var hold = ResidentLookup.Gate(owner, home).Acquire();
            ObjectDisposedException.ThrowIf(owner._closed, owner);
            var index = ResidentLookup.FindExisting(owner, home, hash, key, out _);
            if (index < 0)
                return false;
            var arena = ResidentLookup.Arena(owner, index);
            var old = owner._residentIndex.Entries[index].Region;
            if (old.Length < 262144 || arena.ReadGroupOf(old) == null || old.Length > 2 * 1024 * 1024)
                return false;
            if (!CapacityLedger.TransferStandbyCharge(owner, home & (owner._residentIndex.StripeCount - 1), next.Bytes.Length - old.Length))
                return false;
            _ = CapacityLedger.TrySetExcess(owner, index, 0);
            owner._largeValues.Standby[lane] = arena.SwapReadGroup(old, next);
            owner._residentIndex.Entries[index].Region = new ValueAllocator.Region(old.Page, 0, next.Bytes.Length);
            owner._residentIndex.Entries[index].Slot.Size = size;
            owner._residentIndex.Entries[index].Slot.HasExpiry = deadline != 0;
            ResidentWriter.MarkUpdated(owner, home, index);
            _ = Interlocked.Increment(ref owner.PublishedLarge);
            return true;
        }

        private static void FillOutsideGate(
            MemoryStore owner,
            int home,
            ValueAllocator arena,
            ValueAllocator.Region reserved,
            ReadOnlySpan<byte> key,
            ReadOnlySpan<byte> value,
            long deadline)
        {
            var prefix = key.Length + (deadline == 0 ? 0 : 8);
            arena.ReadGroupOf(reserved)?.AlignValue(prefix);
            var bytes = arena.GetBytes(reserved);
            var gate = ResidentLookup.Gate(owner, home);

            // Only a private reservation is copied outside the gate. Accounting and publication hold the gate.
            arena.PrivateFills++;
            gate.Exit();
            try
            {
                key.CopyTo(bytes);
                if (deadline != 0)
                    BinaryPrimitives.WriteInt64LittleEndian(bytes[key.Length..], deadline);
                if (_threadHistory.ReadPreviousInsert)
                    value.CopyTo(bytes[prefix..]);
                else
                    CacheBypassCopy.Write(value, bytes[prefix..], deadline != 0);
            }
            finally
            {
                gate.Enter();
                arena.PrivateFills--;
            }
        }

        private static bool FitsStandby(ValueAllocator.ReadGroup buffer, long required, int capacity) => buffer.Bytes.Length >= required && buffer.Bytes.Length <= capacity;

        private static ValueAllocator.ReadGroup? PrepareStandby(MemoryStore owner, int lane, long required, int capacity)
        {
            var previous = owner._largeValues.Standby[lane];
            if (previous != null && FitsStandby(previous, required, capacity))
                return previous;
            if (!TryReserveStandbyMemory(owner, required, capacity, out var reused))
                return null;
            ValueAllocator.ReadGroup next;
            try
            {
                next = reused ?? new ValueAllocator.ReadGroup(GC.AllocateUninitializedArray<byte>(capacity));
                owner._largeValues.Standby[lane] = next;
            }
            catch
            {
                lock (owner._capacityGate)
                {
                    owner.StandbyCharge -= capacity;
                    owner._capacity.SharedCapacity += capacity;
                }

                throw;
            }

            if (previous != null)
                RecycleStandby(owner, previous);
            return next;
        }

        private static void RecycleStandby(MemoryStore owner, ValueAllocator.ReadGroup previous)
        {
            lock (owner._capacityGate)
            {
                var bytes = previous.Bytes.Length;
                owner.StandbyCharge -= bytes;
                var slot = owner.RecycleCharge + bytes <= 8L * 1024 * 1024 ? Array.IndexOf(owner._largeValues.Recycled, null) : -1;
                if (slot >= 0)
                {
                    owner._largeValues.Recycled[slot] = previous;
                    owner.RecycleCharge += bytes;
                }
                else
                {
                    owner._capacity.SharedCapacity += bytes;
                }
            }
        }

        private static int ReserveStandbyLane(MemoryStore owner, long required, int capacity, bool allowResize)
        {
            for (var attempt = 0; attempt < owner._largeValues.Standby.Length; attempt++)
            {
                var candidate = (_threadHistory.PreferredWriteLane + attempt) % owner._largeValues.Standby.Length;
                if (Interlocked.CompareExchange(ref owner._largeValues.Preparing[candidate], 1, 0) != 0)
                    continue;
                var buffer = owner._largeValues.Standby[candidate];
                if (buffer == null || (buffer.Idle && (allowResize || FitsStandby(buffer, required, capacity))))
                    return candidate;
                Volatile.Write(ref owner._largeValues.Preparing[candidate], 0);
            }

            return -1;
        }

        private static bool TryReserveStandbyMemory(MemoryStore owner, long required, int capacity, out ValueAllocator.ReadGroup? reused)
        {
            reused = null;
            lock (owner._capacityGate)
            {
                for (var i = 0; i < owner._largeValues.Recycled.Length; i++)
                {
                    var entry = owner._largeValues.Recycled[i];
                    if (entry == null || !FitsStandby(entry, required, capacity))
                        continue;
                    if (owner.StandbyCharge + entry.Bytes.Length > 8L * 1024 * 1024)
                        return false;
                    owner._largeValues.Recycled[i] = null;
                    reused = entry;
                    owner.RecycleCharge -= entry.Bytes.Length;
                    owner.StandbyCharge += entry.Bytes.Length;
                    owner.RecycleHits++;
                    return true;
                }

                if (owner.StandbyCharge + capacity > 8L * 1024 * 1024)
                    return false;
                if (owner._capacity.SharedCapacity < capacity)
                    ReleaseRecycled(owner, capacity);
                if (owner._capacity.SharedCapacity < capacity)
                    return false;
                owner.StandbyCharge += capacity;
                owner._capacity.SharedCapacity -= capacity;
                return true;
            }
        }
    }

    private static class ResidentLookup
    {
        internal static void AdvanceHomeEpoch(MemoryStore owner, int home, int index)
        {
            ref var location = ref owner._residentIndex.Epochs[home];
            var observed = Volatile.Read(ref location);
            while (true)
            {
                var next = unchecked(((observed & ~(Ways - 1L)) + Ways) | uint.CreateTruncating((index + 1) & (Ways - 1)));
                var actual = Interlocked.CompareExchange(ref location, next, observed);
                if (actual == observed)
                    return;
                observed = actual;
            }
        }

        internal static ValueAllocator Arena(MemoryStore owner, int index) => owner._residentIndex.Arenas[(index / Ways) & (owner._residentIndex.StripeCount - 1)];

        internal static Span<byte> Block(MemoryStore owner, int index) =>
            Arena(owner, index).GetBytes(owner._residentIndex.Entries[index].Region)[..owner._residentIndex.Entries[index].Slot.Length];

        /// <summary>
        /// Only a full home bucket reaches this path. Keep the normal eviction cursor
        /// if its buffer fits, and never introduce a dirty eviction for a clean victim.
        /// </summary>
        /// <param name="owner">MemoryStore containing the candidate slots.</param>
        /// <param name="first">Slot selected by the eviction cursor.</param>
        /// <param name="required">Capacity required for the replacement record, in bytes.</param>
        /// <returns>Slot index whose buffer can be reused, or the original eviction slot.</returns>
        internal static int ChooseWriteVictim(MemoryStore owner, int first, long required)
        {
            var bucketStart = first & ~(Ways - 1);
            var largest = required * 2;
            for (var i = 0; i < 4; i++)
            {
                var candidate = bucketStart + ((first + i) & (Ways - 1));
                var capacity = owner._residentIndex.Entries[candidate].Region.Length;
                if (capacity >= required && capacity <= largest && (owner._residentIndex.Entries[first].Slot.Dirty || !owner._residentIndex.Entries[candidate].Slot.Dirty))
                    return candidate;
            }

            return first;
        }

        internal static long Deadline(MemoryStore owner, int index)
        {
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            return slot is { Present: true, HasExpiry: true } ? BinaryPrimitives.ReadInt64LittleEndian(Block(owner, index)[slot.KeySize..]) : 0;
        }

        internal static int FindExisting(MemoryStore owner, int set, ulong hash, ReadOnlySpan<byte> key, out Span<byte> bytes)
        {
            var tag = Tag(hash);
            var found = FindKey(owner, set, tag, key, out bytes);
            if (found >= 0)
                return found;
            int used = owner._residentIndex.Overflow[set];
            if (used == 0)
                return -1;
            var walk = new OverflowProbe(set, hash, owner._residentIndex.Overflow.Length, owner._residentIndex.StripeCount);
            for (var mask = used; mask != 0; mask >>= 1)
            {
                if (!walk.Next(out var bucket))
                    break;
                if ((mask & 1) == 0)
                    continue;
                found = FindKey(owner, bucket, tag, key, out bytes);
                if (found >= 0)
                    return found;
            }

            return -1;
        }

        internal static int FindKey(MemoryStore owner, int set, byte tag, ReadOnlySpan<byte> key, out Span<byte> bytes)
        {
            var first = set * Ways;
            var remaining = owner._residentIndex.Tags.AsSpan(first, Ways);
            while (!remaining.IsEmpty)
            {
                var match = remaining.IndexOf(tag);
                if (match < 0)
                    break;
                var index = first + Ways - remaining.Length + match;
                remaining = remaining[(match + 1)..];
                if (owner._residentIndex.Entries[index].Slot.KeySize != key.Length)
                    continue;
                bytes = Block(owner, index);
                if (key.SequenceEqual(bytes[..key.Length]))
                    return index;
            }

            bytes = default;
            return -1;
        }

        internal static BucketGroup Gate(MemoryStore owner, int set) => owner._residentIndex.Gates[set & (owner._residentIndex.StripeCount - 1)];

        internal static int ImageLane(MemoryStore owner, int set, ulong hash) => ((set & (owner._residentIndex.StripeCount - 1)) << 1) | int.CreateTruncating((hash >> 40) & 1);

        internal static Location Locate(MemoryStore owner, int set, ulong hash, ReadOnlySpan<byte> key)
        {
            var found = FindExisting(owner, set, hash, key, out _);
            return found >= 0 ? new Location(found, true) : LocateVacancy(owner, set, hash);
        }

        internal static Location LocateVacancy(MemoryStore owner, int set, ulong hash)
        {
            var bucket = set;
            var walk = new OverflowProbe(set, hash, owner._residentIndex.Overflow.Length, owner._residentIndex.StripeCount);
            do
            {
                var empty = owner._residentIndex.Tags.AsSpan(bucket * Ways, Ways).IndexOf(byte.MinValue);
                if (empty >= 0)
                    return new Location((bucket * Ways) + empty, false);
            }
            while (walk.Next(out bucket));

            return new Location((set * Ways) + int.CreateTruncating(owner._residentIndex.Epochs[set] & (Ways - 1)), false);
        }

        internal static void RecordOverflow(MemoryStore owner, int set, int index, ulong hash)
        {
            var target = index / Ways;
            if (target == set)
                return;
            var cursor = set;
            var depth = 0;
            var walk = new OverflowProbe(set, hash, owner._residentIndex.Overflow.Length, owner._residentIndex.StripeCount);
            while (walk.Next(out var candidate))
            {
                cursor = candidate;
                depth++;
                if (cursor == target)
                    break;
            }

            if (cursor != target)
                throw new InvalidOperationException("Unreachable overflow bucket");
            owner._residentIndex.Overflow[set] |= byte.CreateTruncating(1 << (depth - 1));
        }

        internal static int HomeOf(MemoryStore owner, ulong hash) => KeyHasher.Reduce(hash, owner._residentIndex.Overflow.Length);

        internal static byte Tag(ulong hash) => byte.CreateTruncating(1 + (((hash >> 56) * 255) >> 8));
    }

    private static class ResidentReader
    {
        internal static int CompleteResidentRead(MemoryStore owner, ResidentRead read, Span<byte> destination)
        {
            if (read.Group == null)
                return read.Size;
            try
            {
                read.Group.Bytes.AsSpan(read.Offset, read.Size).CopyTo(destination);
                AccountResidentRead(owner, read.Size);
                return read.Size;
            }
            finally
            {
                read.Group.Exit();
            }
        }

        internal static void ExpireCold(MemoryStore owner, int set, ulong hash, ReadOnlySpan<byte> key, long expiry, long now)
        {
            if (expiry == 0 || expiry > now)
                return;
            owner._disk.For(hash).Remove(hash, key);
            Volatile.Write(ref owner._residentIndex.Epochs[set], unchecked(owner._residentIndex.Epochs[set] + Ways));
        }

        internal static bool PreferCachedCopy(MemoryStore owner, ulong hash, int size)
        {
            var reuse = _writerHistory.ReusesSoon(owner._storeIdentity, hash, size);
            if (_threadHistory.ReadOwner != owner._storeIdentity || _threadHistory.RecentReadBytes < size)
                return reuse;
            _threadHistory.RecentReadBytes -= size;
            return true;
        }

        internal static void RemoveBackingRecord(MemoryStore owner, ulong hash, ReadOnlySpan<byte> key)
        {
            var disk = owner._disk.For(hash);
            if (!disk.HasNoBackingRecord(hash) && disk.GetUnderResidentStripe(hash, key, [], long.MinValue, out _) >= 0)
                disk.Remove(hash, key);
        }

        internal static int ReadHot(MemoryStore owner, int set, int index, ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now)
        {
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            if (slot.HasExpiry && ResidentLookup.Deadline(owner, index) <= now)
            {
                RemoveBackingRecord(owner, hash, key);
                ResidentWriter.Drop(owner, index);
                Volatile.Write(ref owner._residentIndex.Epochs[set], unchecked(owner._residentIndex.Epochs[set] + Ways));
                return -1;
            }

            if (slot.Size <= destination.Length)
                ResidentLookup.Block(owner, index).Slice(slot.ValueOffset, slot.Size).CopyTo(destination);
            return slot.Size;
        }

        internal static int ReadLocked(MemoryStore owner, int set, ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now)
        {
            var canPromote = !key.Overlaps(destination);
            var size = owner._disk.For(hash).GetUnderResidentStripe(hash, key, destination, now, out var expiry);
            if (size < 0)
            {
                ExpireCold(owner, set, hash, key, expiry, now);
                return -1;
            }

            if (canPromote && size <= destination.Length)
                BackingReader.PromoteBackingRead(owner, new BackingRead(key, destination, now, hash, set), destination[..size], expiry);
            return size;
        }

        internal static int ReadPublished(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now)
        {
            var laneId = ResidentLookup.ImageLane(owner, home, hash);
            var pair = Volatile.Read(ref owner._largeValues.Publications[laneId]);
            if (pair != null && Volatile.Read(ref pair.Current) is { } snapshot)
            {
                _ = Interlocked.Increment(ref snapshot.Readers);
                try
                {
                    if (ReferenceEquals(snapshot, Volatile.Read(ref pair.Current)) && snapshot.Epoch == Volatile.Read(ref owner._residentIndex.Epochs[home]) &&
                        snapshot.Hash == hash && snapshot.Length == key.Length && (snapshot.Expiry == 0 || now < snapshot.Expiry) &&
                        key.SequenceEqual(snapshot.Bytes.AsSpan(0, key.Length)))
                    {
                        ObjectDisposedException.ThrowIf(Volatile.Read(ref owner._closed), owner);
                        if (destination.Length >= 4096)
                            snapshot.Bytes.AsSpan(key.Length, 4096).CopyTo(destination);
                        return 4096;
                    }
                }
                finally
                {
                    _ = Interlocked.Decrement(ref snapshot.Readers);
                }
            }

            var image = Volatile.Read(ref owner._largeValues.Images[laneId]);
            if (image == null || image.Hash != hash || image.KeyLength != key.Length || image.Epoch != Volatile.Read(ref owner._residentIndex.Epochs[home]) ||
                (image.Expiry != 0 && now >= image.Expiry) || !key.SequenceEqual(image.Data.AsSpan(0, image.KeyLength)))
                return -1;
            ObjectDisposedException.ThrowIf(Volatile.Read(ref owner._closed), owner);
            var value = image.Data.AsSpan(image.Offset);
            if (value.Length <= destination.Length)
                value.CopyTo(destination);
            return value.Length;
        }

        internal static int ReadUnderHomeOrBacking(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now, out bool fromRam)
        {
            // Maintenance acquires the lifetime before the resident groups.
            using var generation = OwnedRecords.ProtectBackingGeneration(owner, home);
            return ReadWithGenerationLease(owner, new BackingRead(key, destination, now, hash, home), out fromRam);
        }

        internal static ResidentRead ReadUnderLane(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now)
        {
            var tag = ResidentLookup.Tag(hash);
            var lane = ResidentLookup.Gate(owner, home).Lane(((home >> owner._residentIndex.StripeShift) << 2) | (tag & 3));
            lock (lane.Gate)
            {
                ObjectDisposedException.ThrowIf(owner._closed, owner);
                var found = ResidentLookup.FindKey(owner, home, tag, key, out var bytes);
                lane.Wait(found);
                return found < 0 || IsExpired(owner, found, bytes, now) ? ResidentRead.Miss : ReadSlot(owner, found, hash, bytes, destination);
            }
        }

        private static void AccountResidentRead(MemoryStore owner, int size)
        {
            if (_threadHistory.ReadOwner != owner._storeIdentity)
            {
                _threadHistory.ReadOwner = owner._storeIdentity;
                _threadHistory.RecentReadBytes = 0;
            }

            _threadHistory.RecentReadBytes = Math.Min(16 << 20, _threadHistory.RecentReadBytes + Math.Min(size, 16 << 20));
        }

        private static bool IsExpired(MemoryStore owner, int index, ReadOnlySpan<byte> bytes, long now)
        {
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            return slot.HasExpiry && BinaryPrimitives.ReadInt64LittleEndian(bytes[slot.KeySize..]) <= now;
        }

        private static int ReadWithGenerationLease(MemoryStore owner, in BackingRead request, out bool fromRam)
        {
            var home = request.Set;
            var local = ResidentRead.Miss;
            var head = 0L;
            var epoch = 0L;
            using (ResidentLookup.Gate(owner, home).Acquire())
            {
                ObjectDisposedException.ThrowIf(owner._closed, owner);
                var index = ResidentLookup.FindExisting(owner, home, request.Hash, request.Key, out var bytes);
                if (index >= 0)
                {
                    if (IsExpired(owner, index, bytes, request.Now))
                    {
                        var size = ReadHot(owner, home, index, request.Hash, request.Key, request.Destination, request.Now);
                        fromRam = size >= 0;
                        return size;
                    }

                    fromRam = true;
                    LargeValuePublisher.ConsiderPromotion(owner, home, index, request.Hash);
                    local = ReadSlot(owner, index, request.Hash, bytes, request.Destination);
                    if (local.Group == null)
                        return local.Size;
                }
                else
                {
                    if (owner._residentIndex.ReadCache?.Find(home, request.Hash, request.Key) is { Array: not null } copy)
                    {
                        if (copy.Count <= request.Destination.Length)
                            copy.AsSpan().CopyTo(request.Destination);
                        fromRam = true;
                        return copy.Count;
                    }

                    fromRam = false;
                    var disk = owner._disk.For(request.Hash);
                    if (disk.HasNoBackingRecord(request.Hash))
                        return -1;
                    head = disk.CaptureHead(request.Hash);
                    epoch = owner._residentIndex.Epochs[home];
                    _ = Interlocked.Increment(ref owner._residentIndex.ObservedVersions[home]);
                }
            }

            if (local.Group != null)
            {
                fromRam = true;
                return CompleteResidentRead(owner, local, request.Destination);
            }

            try
            {
                return BackingReader.ReadFromBacking(owner, in request, head, epoch, out fromRam);
            }
            finally
            {
                _ = Interlocked.Decrement(ref owner._residentIndex.ObservedVersions[home]);
            }
        }

        private static ResidentRead ReadSlot(MemoryStore owner, int index, ulong hash, ReadOnlySpan<byte> bytes, Span<byte> destination)
        {
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            var size = slot.Size;
            if (destination.Length < size)
                return new ResidentRead(size, 0, null);
            var group = owner._residentIndex.Entries[index].Region.Layout < 0 ? ResidentLookup.Arena(owner, index).ReadGroupOf(owner._residentIndex.Entries[index].Region) : null;
            if (group == null)
            {
                bytes[slot.ValueOffset..].CopyTo(destination);
                return new ResidentRead(size, 0, null);
            }

            var offset = slot.ValueOffset + group.Start;
            if (size == 65536 && _threadHistory.PreviousInsertHash == hash)
                _threadHistory.ReadPreviousInsert = true;
            group.Enter();
            return new ResidentRead(size, offset, group);
        }
    }

    private static class ResidentWriter
    {
        internal static void Drop(MemoryStore owner, int index)
        {
            var data = owner._residentIndex.Entries[index].Region;
            _ = CapacityLedger.TrySetExcess(owner, index, 0);
            ResidentLookup.Arena(owner, index).Release(data);
            owner._capacity.FreeBytes[(index / Ways) & (owner._residentIndex.StripeCount - 1)] += data.Length;
            CapacityLedger.ReturnCapacity(owner, (index / Ways) & (owner._residentIndex.StripeCount - 1));
            owner._residentIndex.Entries[index].Region = default;
            if (owner._residentIndex.Published is { } published)
                Volatile.Write(ref published[index], null);
            owner._residentIndex.Tags[index] = 0;
            owner._residentIndex.Entries[index].Slot.Present = false;
            owner._residentIndex.Entries[index].Slot.Dirty = false;
        }

        internal static void Install(MemoryStore owner, (int Set, int Index, ulong Hash, bool SameKey) target, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline, bool dirty, ReadOnlySpan<byte> header = default)
        {
            var (set, index, hash, sameKey) = target;
            if (!sameKey)
                owner._residentIndex.ReadCache?.Forget(set, hash, key);
            ref var slot = ref owner._residentIndex.Entries[index].Slot;
            if (slot.Present && !sameKey)
                InvalidatePreviousHome(owner, set, index, slot.KeySize);

            ResidentLookup.RecordOverflow(owner, set, index, hash);

            var length = checked(key.Length + header.Length + value.Length + (deadline != 0 ? 8 : 0));
            var arena = ResidentLookup.Arena(owner, index);

            // Only a record already shared with a reader needs copy-on-write.
            var data = owner._residentIndex.ImmutableRecords
                ? ReplaceRegion(owner, set, index, length, arena)
                : EnsureRegion(owner, set, index, length, slot.Present, arena);
            var recordLock = arena.ReadGroupOf(data);
            recordLock?.WaitForReaders();
            recordLock?.AlignValue(key.Length + (deadline != 0 ? 8 : 0));
            var block = arena.GetBytes(data)[..length];
            key.CopyTo(block);
            if (deadline != 0)
                BinaryPrimitives.WriteInt64LittleEndian(block[key.Length..], deadline);
            var destination = block[(key.Length + (deadline != 0 ? 8 : 0))..];
            header.CopyTo(destination);
            destination = destination[header.Length..];
            if (!owner._residentIndex.ImmutableRecords && value.Length == 65536 && dirty)
            {
                if (_threadHistory.ReadPreviousInsert)
                    value.CopyTo(destination);
                else
                    CacheBypassCopy.Write(value, destination, deadline != 0);
                _threadHistory.PreviousInsertHash = hash;
                _threadHistory.ReadPreviousInsert = false;
            }
            else
            {
                value.CopyTo(destination);
            }

            _ = CapacityLedger.TrySetExcess(owner, index, 0);
            owner._residentIndex.Tags[index] = ResidentLookup.Tag(hash);
            slot.KeySize = key.Length;
            slot.Size = header.Length + value.Length;
            slot.HasExpiry = deadline != 0;
            slot.Dirty = dirty;
            slot.Present = true;
            if (owner._residentIndex.Published is { } published)
                Volatile.Write(ref published[index], null);

            Volatile.Write(
                ref owner._residentIndex.Epochs[set],
                unchecked(((owner._residentIndex.Epochs[set] & ~(Ways - 1L)) + Ways) | uint.CreateTruncating((index + 1) & (Ways - 1))));
        }

        internal static void MarkUpdated(MemoryStore owner, int home, int index)
        {
            owner._residentIndex.Entries[index].Slot.Dirty = true;
            Volatile.Write(
                ref owner._residentIndex.Epochs[home],
                unchecked(((owner._residentIndex.Epochs[home] & ~(Ways - 1L)) + Ways) | uint.CreateTruncating((index + 1) & (Ways - 1))));
        }

        internal static void SetWithBacking(MemoryStore owner, int set, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline)
        {
            using var generation = OwnedRecords.ProtectBackingGeneration(owner, set);
            ObjectDisposedException.ThrowIf(owner._closed, owner);
            using (ResidentLookup.Gate(owner, set).Acquire())
            {
                var spot = ResidentLookup.Locate(owner, set, hash, key);
                if (!spot.Found && owner._residentIndex.Entries[spot.Index].Slot.Present)
                {
                    var required = long.CreateTruncating(key.Length) + value.Length + (deadline == 0 ? 0 : 8);
                    spot = new Location(ResidentLookup.ChooseWriteVictim(owner, spot.Index, required), false);
                }

                ref var slot = ref owner._residentIndex.Entries[spot.Index].Slot;
                if (!CapacityLedger.Fits(owner, set, spot.Index, key.Length, value.Length, deadline))
                {
                    owner._disk.For(hash).Set(hash, key, value, deadline);
                    owner._residentIndex.ReadCache?.Forget(set, hash, key);
                    if (spot.Found)
                        Drop(owner, spot.Index);

                    Volatile.Write(ref owner._residentIndex.Epochs[set], unchecked(owner._residentIndex.Epochs[set] + Ways));
                    return;
                }

                if (!spot.Found)
                    Spill(owner, spot.Index, ref slot);
                Install(owner, (set, spot.Index, hash, spot.Found), key, value, deadline, true);
            }
        }

        internal static void Spill(MemoryStore owner, int index, ref Slot slot, bool populateReadCache = true)
        {
            if (!slot.Dirty)
                return;
            var block = ResidentLookup.Block(owner, index);
            var key = block[..slot.KeySize];
            var hash = KeyHasher.Compute(key, owner._seed);
            owner._disk.For(hash).Set(hash, key, block.Slice(slot.ValueOffset, slot.Size), ResidentLookup.Deadline(owner, index), populateReadCache);
            slot.Dirty = false;
        }

        internal static bool TryOverwriteInLane(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline)
        {
            var tag = ResidentLookup.Tag(hash);
            var lane = ResidentLookup.Gate(owner, home).Lane(((home >> owner._residentIndex.StripeShift) << 2) | (tag & 3));
            ValueAllocator.ReadGroup holder;
            Span<byte> destination;
            lock (lane.Gate)
            {
                ObjectDisposedException.ThrowIf(owner._closed, owner);
                var found = ResidentLookup.FindKey(owner, home, tag, key, out var bytes);
                lane.Wait(found);
                if (found < 0 || CapacityLedger.HasRetainedSlack(owner, found))
                    return false;
                ref var slot = ref owner._residentIndex.Entries[found].Slot;
                var group = owner._residentIndex.Entries[found].Region.Layout < 0
                    ? ResidentLookup.Arena(owner, found).ReadGroupOf(owner._residentIndex.Entries[found].Region)
                    : null;
                if (slot.Size != value.Length || slot.HasExpiry != (deadline != 0) || (value.Length >= 262144 && group?.Idle == false))
                    return false;

                if (value.Length < 262144)
                    group?.WaitForReaders();
                if (deadline != 0)
                    BinaryPrimitives.WriteInt64LittleEndian(bytes[slot.KeySize..], deadline);
                if (value.Length <= 4096 || group == null || Volatile.Read(ref lane.Copy) != null)
                {
                    CopyResidentValue(owner, hash, value, bytes[slot.ValueOffset..], deadline);
                    slot.Dirty = true;
                    if (Volatile.Read(ref owner._residentIndex.ObservedVersions[home]) != 0)
                        ResidentLookup.AdvanceHomeEpoch(owner, home, found);
                    return true;
                }

                destination = bytes.Slice(slot.ValueOffset, value.Length);
                slot.Dirty = true;
                if (Volatile.Read(ref owner._residentIndex.ObservedVersions[home]) != 0)
                    ResidentLookup.AdvanceHomeEpoch(owner, home, found);
                holder = group;
                holder.EnterCopy();
                lane.Index = found;
                Volatile.Write(ref lane.Copy, holder);
            }

            try
            {
                CopyResidentValue(owner, hash, value, destination, deadline);
            }
            finally
            {
                Volatile.Write(ref lane.Copy, null);
                holder.ExitCopy();
            }

            return true;
        }

        internal static bool TrySetInHome(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline, ReadOnlySpan<byte> header = default)
        {
            var gate = ResidentLookup.Gate(owner, home);
            if (gate.SingleGate is { IsHeldByCurrentThread: true })
                return SetInHomeLocked(owner, home, hash, key, value, deadline, header);

            using var hold = gate.Acquire();
            return SetInHomeLocked(owner, home, hash, key, value, deadline, header);
        }

        private static void InvalidatePreviousHome(MemoryStore owner, int set, int index, int keySize)
        {
            var oldHome = owner.HomeOf(ResidentLookup.Block(owner, index)[..keySize]);
            if (oldHome != set)
                Volatile.Write(ref owner._residentIndex.Epochs[oldHome], unchecked(owner._residentIndex.Epochs[oldHome] + Ways));
        }

        private static bool SetInHomeLocked(MemoryStore owner, int home, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long deadline, ReadOnlySpan<byte> header)
        {
            owner.ResidentWriteLocked?.Invoke(home & (owner._residentIndex.StripeCount - 1));
            ObjectDisposedException.ThrowIf(owner._closed, owner);
            var index = ResidentLookup.FindExisting(owner, home, hash, key, out var current);
            var length = checked(header.Length + value.Length);
            if (index >= 0)
            {
                if (header.IsEmpty && !owner._residentIndex.ImmutableRecords && TryReuseResidentRegion(owner, home, index, hash, current, value, deadline))
                    return true;
                if (!CapacityLedger.Fits(owner, home, index, key.Length, length, deadline))
                    return false;
                Install(owner, (home, index, hash, true), key, value, deadline, true, header);
                return true;
            }

            var empty = owner._residentIndex.Tags.AsSpan(home * Ways, Ways).IndexOf(byte.MinValue);
            if (empty < 0)
                return false;
            var target = (home * Ways) + empty;
            if (!CapacityLedger.Fits(owner, home, target, key.Length, length, deadline))
                return false;
            if (header.IsEmpty && !owner._residentIndex.ImmutableRecords && value.Length == 65536 && key.Length <= 256)
                return LargeValuePublisher.TryFillOutsideGate(owner, home, target, hash, key, value, deadline);
            Install(owner, (home, target, hash, false), key, value, deadline, true, header);
            return true;
        }

        private static bool CanReuseResidentRegion(MemoryStore owner, int index, int valueOffset, int oldSize, int newSize, int capacity)
        {
            var required = long.CreateTruncating(valueOffset) + newSize;
            var reuseLarge = newSize >= 262144 && capacity <= 2 * 1024 * 1024 && (required * 4) + 511 >= capacity;
            var smallStandalone = capacity is > 4096 and <= 8192;
            var retain = (reuseLarge || smallStandalone) && oldSize != newSize && required * 2 < capacity;
            var reuse = (!CapacityLedger.HasRetainedSlack(owner, index) && oldSize == newSize) || required * 2 >= capacity || retain;
            return newSize < 1 << 30 && required <= capacity && reuse && CapacityLedger.TrySetExcess(owner, index, retain ? int.CreateTruncating(capacity - required) : 0);
        }

        private static void CopyResidentValue(MemoryStore owner, ulong hash, ReadOnlySpan<byte> value, Span<byte> destination, long deadline)
        {
            if (value.Length > 4096 && ResidentReader.PreferCachedCopy(owner, hash, value.Length))
                value.CopyTo(destination);
            else if (value.Length > 4096 || (value.Length == 4096 && !PreferCachedFourKiB(owner, hash)))
                CacheBypassCopy.Write(value, destination, deadline != 0);
            else
                value.CopyTo(destination);
        }

        private static ValueAllocator.Region EnsureRegion(MemoryStore owner, int set, int index, int length, bool present, ValueAllocator arena)
        {
            var data = owner._residentIndex.Entries[index].Region;
            if (length <= data.Length && (long.CreateTruncating(length) * 2 >= data.Length ||
                                          !arena.CanAllocate(length, owner._capacity.Limits[set & (owner._residentIndex.StripeCount - 1)], data)))
                return data;
            var step = Math.Max(8, 1 << Math.Max(0, BitOperations.Log2(uint.CreateTruncating(Math.Max(1, length))) - 4));
            if (!present && length is > 4096 and <= 4160)
                step = 64;
            if (length >= 65536)
                step = Math.Min(step, 512);
            var capacity = int.CreateTruncating(
                Math.Min(CapacityLedger.Available(owner, set, index), (long.CreateTruncating(length) + step - 1) & -long.CreateTruncating(step)));
            if (!arena.CanAllocate(capacity, owner._capacity.Limits[set & (owner._residentIndex.StripeCount - 1)], data))
                capacity = length;
            return ReplaceRegion(owner, set, index, capacity, arena);
        }

        private static ValueAllocator.Region ReplaceRegion(MemoryStore owner, int set, int index, int capacity, ValueAllocator arena)
        {
            var data = owner._residentIndex.Entries[index].Region;
            if (data.Length == capacity && owner._residentIndex.Published is { } published && published[index] is not { Length: > 0 })
                return data;

            var next = arena.Allocate(capacity);
            _ = CapacityLedger.TrySetExcess(owner, index, 0);
            arena.Release(data);
            owner._capacity.FreeBytes[set & (owner._residentIndex.StripeCount - 1)] -= capacity - data.Length;
            if (capacity < data.Length)
                CapacityLedger.ReturnCapacity(owner, set & (owner._residentIndex.StripeCount - 1));
            owner._residentIndex.Entries[index].Region = next;

            return next;
        }

        private static bool PreferCachedFourKiB(MemoryStore owner, ulong hash) => _fourHistory.ReusesSoon(owner._storeIdentity, hash, 4096, 16 << 20);

        private static bool TryReuseResidentRegion(MemoryStore owner, int home, int index, ulong hash, Span<byte> current, ReadOnlySpan<byte> value, long deadline)
        {
            ref var hit = ref owner._residentIndex.Entries[index].Slot;
            if (hit.HasExpiry != (deadline != 0))
                return false;
            var region = owner._residentIndex.Entries[index].Region;
            if (region.Layout > 0 && value.Length < 4096 && value.Length == hit.Size && !CapacityLedger.HasRetainedSlack(owner, index))
            {
                if (deadline != 0)
                    BinaryPrimitives.WriteInt64LittleEndian(current[hit.KeySize..], deadline);
                value.CopyTo(current[hit.ValueOffset..]);
                MarkUpdated(owner, home, index);
                return true;
            }

            var record = ResidentLookup.Arena(owner, index).GetBytes(region);
            if (!CanReuseResidentRegion(owner, index, hit.ValueOffset, hit.Size, value.Length, record.Length))
                return false;
            ResidentLookup.Arena(owner, index).ReadGroupOf(region)?.WaitForReaders();
            if (deadline != 0)
                BinaryPrimitives.WriteInt64LittleEndian(record[hit.KeySize..], deadline);
            var target = record.Slice(hit.ValueOffset, value.Length);
            if (value.Length > 4096 || (value.Length == 4096 && !PreferCachedFourKiB(owner, hash)))
                CacheBypassCopy.Write(value, target, deadline != 0);
            else
                value.CopyTo(target);
            hit.Size = value.Length;
            MarkUpdated(owner, home, index);
            if (value.Length != 4096 || hit.KeySize > 64)
                return true;
            var pair = owner._largeValues.Publications[ResidentLookup.ImageLane(owner, home, hash)];
            if (pair?.Current?.Hash == hash)
                LargeValuePublisher.Publish(owner, pair, home, index, hash);

            return true;
        }
    }

    private static class CapacityLedger
    {
        internal static int Available(MemoryStore owner, int set, int index) => int.CreateTruncating(
            Math.Min(Array.MaxLength, owner._capacity.FreeBytes[set & (owner._residentIndex.StripeCount - 1)] + owner._residentIndex.Entries[index].Region.Length));

        internal static bool Fits(MemoryStore owner, int set, int index, int keySize, int valueSize, long deadline, bool promoting = false)
        {
            if (valueSize >= 1 << 30)
                return false;
            var length = long.CreateTruncating(keySize) + valueSize + (deadline != 0 ? 8 : 0);
            var old = owner._residentIndex.Entries[index].Region;
            if (length <= old.Length)
                return true;
            if (length > Array.MaxLength)
                return false;
            var stripe = set & (owner._residentIndex.StripeCount - 1);
            var needed = Math.Max(
                length - old.Length - owner._capacity.FreeBytes[stripe],
                ResidentLookup.Arena(owner, index).RequiredBudget(int.CreateTruncating(length), old) - owner._capacity.Limits[stripe]);
            if (needed <= 0)
                return true;
            lock (owner._capacityGate)
            {
                if (needed > owner._capacity.SharedCapacity)
                    LargeValuePublisher.ReleaseRecycled(owner, needed);
                if (promoting && needed > owner._capacity.SharedCapacity)
                {
                    var extra = needed - owner._capacity.SharedCapacity;
                    if (extra > owner._capacity.PromotionRoom)
                        return false;
                    owner._capacity.SharedCapacity += extra;
                    owner._capacity.PromotionRoom -= extra;
                }

                if (needed > owner._capacity.SharedCapacity)
                    return false;
                var grant = Math.Min(owner._capacity.SharedCapacity, Math.Max(needed, LoanUnit(owner, stripe)));
                owner._capacity.SharedCapacity -= grant;
                owner._capacity.Limits[stripe] += grant;
                owner._capacity.FreeBytes[stripe] += grant;
            }

            return true;
        }

        internal static bool HasRetainedSlack(MemoryStore owner, int index) => (owner._capacity.RetainedMasks[index / Ways] & (1u << (index % Ways))) != 0;

        internal static void ReturnCapacity(MemoryStore owner, int stripe)
        {
            var surplus = Math.Min(
                owner._capacity.Limits[stripe] - owner._capacity.BaseLimits[stripe],
                Math.Min(owner._capacity.FreeBytes[stripe], owner._capacity.Limits[stripe] - owner._residentIndex.Arenas[stripe].Committed));
            if (surplus < LoanUnit(owner, stripe) && !(surplus > 0 && owner._residentIndex.Arenas[stripe].Committed == 0))
                return;
            owner._capacity.Limits[stripe] -= surplus;
            owner._capacity.FreeBytes[stripe] -= surplus;
            lock (owner._capacityGate)
                owner._capacity.SharedCapacity += surplus;
        }

        internal static bool TrySetExcess(MemoryStore owner, int index, int requested)
        {
            var current = HasRetainedSlack(owner, index) ? owner._residentIndex.Entries[index].Region.Length - owner._residentIndex.Entries[index].Slot.Length : 0;
            var delta = requested - current;
            if (delta == 0)
                return true;
            if (delta < 0)
            {
                _ = Interlocked.Add(ref owner.RetainedSlack, delta);
            }
            else
            {
                var observed = Volatile.Read(ref owner.RetainedSlack);
                while (true)
                {
                    var next = observed + delta;
                    if (next > 8L * 1024 * 1024)
                        return false;
                    var actual = Interlocked.CompareExchange(ref owner.RetainedSlack, next, observed);
                    if (actual == observed)
                        break;
                    observed = actual;
                }
            }

            // The slot's stripe serializes all changes to this bucket's mask.
            ref var mask = ref owner._capacity.RetainedMasks[index / Ways];
            var bit = 1u << (index % Ways);
            if (requested == 0)
                mask &= ~bit;
            else
                mask |= bit;
            return true;
        }

        internal static bool TransferStandbyCharge(MemoryStore owner, int stripe, int delta)
        {
            if (delta == 0)
                return true;
            lock (owner._capacityGate)
            {
                if (owner.StandbyCharge - delta > 8L * 1024 * 1024)
                    return false;
                var transfer = Math.Max(delta, owner._capacity.BaseLimits[stripe] - owner._capacity.Limits[stripe]);
                var extra = transfer - delta;
                if (extra > owner._capacity.SharedCapacity)
                    LargeValuePublisher.ReleaseRecycled(owner, extra);
                if (extra > owner._capacity.SharedCapacity)
                    return false;
                owner._capacity.SharedCapacity -= extra;
                owner.StandbyCharge -= delta;
                owner._capacity.Limits[stripe] += transfer;
                owner._capacity.FreeBytes[stripe] += extra;
                return true;
            }
        }

        private static long LoanUnit(MemoryStore owner, int stripe) => Math.Clamp(owner._capacity.BaseLimits[stripe] / 32, 256, 65536);
    }

    private static class StoreLayout
    {
        internal static (long TotalBudget, long RuntimeReserve, long FileReserve, long FixedState, long HotBudget, int Sets, int InitialSlotBytes, bool RamHeads) CalculateLayout(
            int buckets,
            long totalBudget,
            in OpenOptions options,
            bool usesReleasedPair)
        {
            var (slotSize, historySlots, maxSets, _, _, _, immutableRecords, scratchBudget) = options;

            // Reservations are charged up front. The Linux cgroup separately enforces the total.
            var runtimeReserve = 48 * MiB;
            var fileReserve = totalBudget / 4;
            var fixedState = (64L * 8 * 8) + 32 + (8L * (65536 + 128)) + 4096 + (2L * StripesFor(maxSets) * 8704) + 16384 + (160 * 1024L) + (192 * 1024L) +
                             (historySlots == 0 ? 0 : (128 * 1024L) + (8L * historySlots));

            if (usesReleasedPair)
                fixedState += ValueAllocator.ReleasedPair.Charge;
            fixedState += StripesFor(maxSets) * 1536L;

            // Reserve the record lane copy state, its Lock reference and the dedicated Lock.
            fixedState += (StripesFor(maxSets) * 32L * 64L) + 32;

            // The paired and medium value pools each own one Lock.
            fixedState += 2 * 40L;
            var headCharge = DiskStore.HeadCharge(buckets);
            var ramHeads = BitConverter.IsLittleEndian && headCharge + HotCharge(1, slotSize, immutableRecords) <= totalBudget - runtimeReserve - fileReserve - fixedState;
            if (ramHeads)
                fixedState += headCharge;
            var charge = RecordCache.Charge(RecordCacheBytes);
            var reclaimFile = Math.Min(charge, Math.Max(0, fileReserve - (4 * MiB)));
            if (runtimeReserve - (charge - reclaimFile) < 24 * MiB)
                throw new ArgumentOutOfRangeException(nameof(totalBudget));
            fileReserve -= reclaimFile;
            runtimeReserve -= charge - reclaimFile;
            fixedState += charge;

            if (scratchBudget != null)
            {
                var extra = ScratchCharge(buckets, ramHeads, historySlots, charge);
                fixedState += extra;
                totalBudget = checked(totalBudget + extra);
            }

            var hotBudget = totalBudget - runtimeReserve - fileReserve - fixedState;
            var cellsRequested = long.CreateTruncating(maxSets) * Ways;
            var payloadRoom = hotBudget - HotCharge(maxSets, 0, immutableRecords);
            var initialSlotBytes = int.CreateTruncating(Math.Clamp(payloadRoom / cellsRequested, 64L, slotSize));
            var sets = 1;
            if (HotCharge(sets, initialSlotBytes, immutableRecords) > hotBudget)
                throw new ArgumentOutOfRangeException(nameof(totalBudget));
            var high = maxSets;
            while (sets < high)
            {
                var mid = sets + ((high - sets + 1) / 2);
                if (HotCharge(mid, initialSlotBytes, immutableRecords) <= hotBudget)
                    sets = mid;
                else
                    high = mid - 1;
            }

            return (totalBudget, runtimeReserve, fileReserve, fixedState, hotBudget, sets, initialSlotBytes, ramHeads);
        }

        internal static BucketGroup[] CreateBucketGroups(int sets, int count, bool immutableRecords)
        {
            var laneCount = int.CreateTruncating(BitOperations.RoundUpToPowerOf2(uint.CreateTruncating(Math.Min(8, (sets + count - 1) / count))));
            var groups = new BucketGroup[count];
            for (var i = 0; i < groups.Length; i++)
                groups[i] = new BucketGroup(immutableRecords ? 1 : 4 * laneCount);
            return groups;
        }

        internal static long[] CreateFreeBudgets(int sets, int count, int initialSlotBytes, ref long sharedCapacity)
        {
            var setBytes = Ways * (initialSlotBytes + 8);
            var budgets = new long[count];
            for (var i = 0; i < budgets.Length; i++)
                budgets[i] = (1L + ((sets - 1 - i) / count)) * setBytes;
            for (var i = 0; i < budgets.Length; i++)
            {
                var reserve = budgets[i] / 4;
                sharedCapacity += reserve;
                budgets[i] -= reserve;
            }

            return budgets;
        }

        internal static long HotCharge(int sets, int bytes, bool immutableRecords)
        {
            var cells = sets * Ways;
            var publicationCharge = immutableRecords ? nint.Size : 0;
            return (cells * (long.CreateTruncating(bytes) + 53 + Unsafe.SizeOf<Slot>() + publicationCharge)) + (sets * 29L) + (StripesFor(sets) * 8L) + 4096;
        }

        internal static int StripesFor(int sets)
        {
            var candidate = Math.Clamp(sets / 8, 1, 128);
            return 1 << BitOperations.Log2(uint.CreateTruncating(candidate));
        }

        internal static void ValidateOptions(int buckets, long totalBudget, int slotSize, int historySlots, int maxSets)
        {
            if (slotSize is < 64 or > 4096)
                throw new ArgumentOutOfRangeException(nameof(slotSize));
            if ((historySlots != 0 && !int.IsPow2(historySlots)) || historySlots > 1 << 20)
                throw new ArgumentOutOfRangeException(nameof(historySlots));
            if (maxSets <= 0 || maxSets > 1 << 20)
                throw new ArgumentOutOfRangeException(nameof(maxSets));
            if (!int.IsPow2(buckets) || buckets < 64)
                throw new ArgumentOutOfRangeException(nameof(buckets));
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(totalBudget);
        }

        private static long ScratchCharge(int buckets, bool ramHeads, int historySlots, long recordCacheCharge)
        {
            // Replace the record cache and prefetcher while preserving hot capacity and reserves.
            var charge = BackingStores.MirrorCharge - recordCacheCharge;
            if (ramHeads)
                charge += BackingStores.HeadCharge(buckets) - DiskStore.HeadCharge(buckets);
            if (historySlots != 0)
                charge -= (128 * 1024L) + (8L * historySlots);
            return charge;
        }
    }

    private sealed class BucketGroup
    {
        private readonly RecordLane[] _lanes;

        internal BucketGroup(int count)
        {
            _lanes = new RecordLane[count];
            for (var i = 0; i < _lanes.Length; i++)
                _lanes[i] = new RecordLane();
        }

        internal Lock? SingleGate => _lanes.Length == 1 ? _lanes[0].Gate : null;

        internal Scope Acquire()
        {
            Enter();
            return new Scope(this);
        }

        internal void Enter()
        {
            var held = 0;
            try
            {
                for (; held < _lanes.Length; held++)
                    _lanes[held].Gate.Enter();

                foreach (var lane in _lanes)
                    lane.Drain();
            }
            catch
            {
                while (held > 0)
                    _lanes[--held].Gate.Exit();
                throw;
            }
        }

        internal void Exit()
        {
            for (var i = _lanes.Length - 1; i >= 0; i--)
                _lanes[i].Gate.Exit();
        }

        internal RecordLane Lane(int row) => _lanes[row & (_lanes.Length - 1)];

        internal readonly struct Scope : IDisposable
        {
            private readonly BucketGroup _group;

            internal Scope(BucketGroup group)
            {
                _group = group;
            }

            public void Dispose() => _group.Exit();
        }

        /// <summary>Structural operations hold all lanes in ascending order. A stable hit takes exactly one.</summary>
        internal sealed class RecordLane
        {
            private ValueAllocator.ReadGroup? _copy;

            internal ref ValueAllocator.ReadGroup? Copy => ref _copy;

            internal Lock Gate { get; } = new();

            internal int Index { get; set; }

            internal void Drain()
            {
                var copy = Volatile.Read(ref Copy);
                copy?.WaitForCopy();
            }

            internal void Wait(int index)
            {
                var copy = Volatile.Read(ref Copy);
                if (copy != null && Index == index)
                    copy.WaitForCopy();
            }
        }
    }

    private sealed class Publication
    {
        private PublishedValue? _current;

        internal PublishedValue A { get; } = new();

        internal PublishedValue B { get; } = new();

        internal ref PublishedValue? Current => ref _current;
    }

    private sealed class PublishedValue
    {
        private int _readers;

        internal byte[] Bytes { get; } = new byte[4160];

        internal long Epoch { get; set; }

        internal long Expiry { get; set; }

        internal ulong Hash { get; set; }

        internal int Length { get; set; }

        internal ref int Readers => ref _readers;
    }
}
