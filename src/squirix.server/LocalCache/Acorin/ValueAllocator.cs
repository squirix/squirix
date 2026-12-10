using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Access is serialized by the containing shard. Free slots link through the bytes they owned.</summary>
internal sealed class ValueAllocator
{
    private const int MediumBlockBytes = 8 * MediumWidth;

    private const uint MediumFreeMask = (1u << 8) - 1;

    private const int MediumWidth = 4160;

    private const int PageBytes = 4096;
    private const int SlotWidth = 66048 + 64;

    private readonly LinkedList<Twin> _available = new();

    private readonly int[] _heads = SizeClassTable.CreateHeads();

    private readonly LinkedList<MediumBlock> _mediumAvailable = new();

    private readonly MediumMappings _mediumMappings;

    private readonly PairPool? _pool;

    private readonly ReleasedPair? _releasedPair;

    private readonly Action<int>? _returned;

    private readonly int _slabBytes;

    private readonly int _stripe;
    private readonly bool _immutableRecords;

    private long _committed;

    private int _freePage = -1;

    private int _pageCount;

    private ValuePage[] _pages = [];

    internal ValueAllocator(
        long budget = PageBytes,
        Action<int>? returned = null,
        int stripe = 0,
        PairPool? pool = null,
        MediumMappings? mappings = null,
        ReleasedPair? releasedPair = null,
        bool immutableRecords = false)
    {
        _releasedPair = releasedPair;
        _mediumMappings = mappings ?? new MediumMappings();
        _pool = pool;
        _returned = returned;
        _stripe = stripe;
        _immutableRecords = immutableRecords;
        ArgumentOutOfRangeException.ThrowIfLessThan(budget, 8);
        _slabBytes = 1 << BitOperations.Log2(uint.CreateTruncating(Math.Min(budget, PageBytes)));
    }

    internal long Committed => Interlocked.Read(ref _committed);

    internal int MediumBlocksCreated { get; private set; }

    internal int PinsMade { get; private set; }

    internal int PrivateFills { get; set; }

    internal int Reuses { get; private set; }

    internal Region Allocate(int length)
    {
        if (length == 0)
            return default;
        if (_immutableRecords)
        {
            var bytes = GC.AllocateUninitializedArray<byte>(checked(length + sizeof(int)));
            var page = TakePageId();
            _pages[page] = new ValuePage { Buffer = bytes };
            _ = Interlocked.Add(ref _committed, OwnedCharge(length));
            return new Region(page, 0, length);
        }

        if (SizeClassTable.Medium(length))
            return AllocateMedium(length);
        if (length > _slabBytes)
        {
            var page = NewPage(length);
            return new Region(page, 0, length);
        }

        var shift = SizeClassTable.Class(length);
        var slotSize = SizeClassTable.Width(shift);
        var id = _heads[shift];
        if (id < 0)
        {
            id = NewPage(FullSlotsBytes(slotSize));
            Link(id, shift);
        }

        ref var p = ref _pages[id];
        var offset = p.Free;
        if (offset < 0)
        {
            offset = p.End;
            p.End += slotSize;
        }
        else
        {
            p.Free = BinaryPrimitives.ReadInt32LittleEndian(p.Buffer.AsSpan(offset));
        }

        if (++p.Used == _slabBytes / slotSize)
            Unlink(id, shift);
        return new Region(id, offset, length);
    }

    internal Span<byte> GetBytes(Region r)
    {
        if (r.Layout == 0)
            return default;
        if (_immutableRecords)
            return _pages[r.Page].Buffer.AsSpan(sizeof(int), r.Length);
        if (_pages[r.Page].MediumOwner is { } block)
            return block.Slice(r.Offset * MediumWidth, r.Length);
        var page = _pages[r.Page].Buffer;
        return r.Layout < 0 ? page.AsSpan(_pages[r.Page].Readers?.Start ?? _pages[r.Page].End, r.Length) : page.AsSpan(r.Layout >> 16, ushort.CreateTruncating(r.Layout));
    }

    internal ArraySegment<byte> GetSharedBytes(Region region, int offset, int length) =>
        region.Length == 0
            ? new ArraySegment<byte>([])
            : new ArraySegment<byte>(_pages[region.Page].Buffer ?? ThrowHelper.Throw<byte[]>(new InvalidOperationException("Acorin record has no backing array.")), offset + sizeof(int), length);

    internal bool CanAllocate(int length, long budget, Region previous) => RequiredBudget(length, previous) <= budget;

    internal void DisposeMediumBlocks()
    {
        for (var i = 0; i < _pageCount; i++)
            _pages[i].MediumOwner?.Dispose();
    }

    internal ReadGroup SwapReadGroup(Region region, ReadGroup prepared)
    {
        ref var page = ref _pages[region.Page];
        var old = page.Readers!;
        _ = Interlocked.Add(ref _committed, prepared.Bytes.Length - old.Bytes.Length);
        page.Buffer = prepared.Bytes;
        page.Readers = prepared;
        return old;
    }

    internal ReadGroup? ReadGroupOf(Region region) => region.Length >= 65536 ? _pages[region.Page].Readers : null;

    internal void Release(Region r)
    {
        if (r.Length == 0)
            return;
        ref var p = ref _pages[r.Page];
        if (_immutableRecords)
        {
            _ = Interlocked.Add(ref _committed, -OwnedCharge(r.Length));
            p = new ValuePage { Next = _freePage };
            _freePage = r.Page;
            return;
        }

        if (r.Length <= _slabBytes)
        {
            var shift = SizeClassTable.Class(r.Length);
            if (p.Used == _slabBytes / SizeClassTable.Width(shift))
                Link(r.Page, shift);
            BinaryPrimitives.WriteInt32LittleEndian(p.Buffer.AsSpan(r.Offset), p.Free);
            p.Free = r.Offset;
            if (--p.Used != 0)
                return;
            Unlink(r.Page, shift);
        }

        if (p.MediumOwner is { } medium)
        {
            if (medium.Free == 0)
                medium.Node = _mediumAvailable.AddFirst(medium);
            medium.Free |= 1U << r.Offset;
            if (medium.Free != MediumFreeMask)
                return;
            _mediumAvailable.Remove(medium.Node!);
            medium.Dispose();
            _ = Interlocked.Add(ref _committed, -MediumBlockBytes);
        }
        else if (p.Readers is { Owner: { } twin } readers)
        {
            ReleasePair(twin, readers);
        }
        else if (p.Readers?.Retire(this) != true)
        {
            _ = Interlocked.Add(ref _committed, -p.Buffer!.Length);
        }

        p = new ValuePage { Next = _freePage };
        _freePage = r.Page;
    }

    internal long RequiredBudget(int length, Region previous)
    {
        if (_immutableRecords)
            return Committed - OwnedCharge(previous.Length) + OwnedCharge(length);
        if (length == 0 || (length <= _slabBytes && _heads[SizeClassTable.Class(length)] >= 0))
            return Committed;
        var old = ReadGroupOf(previous);
        var reclaim = ReclaimableBytes(length, previous, old);
        return Committed - reclaim + AllocationCharge(length);
    }

    internal int TrimSparse(int limit) => _immutableRecords ? 0 : new SparseTrim(this).Run(limit);

    private static long OwnedCharge(int length) => length == 0 ? 0 : (long.CreateTruncating(length) + sizeof(int) + 31) & ~7L;

    private Region AllocateMedium(int length)
    {
        var block = _mediumAvailable.First?.Value;
        if (block == null)
        {
            block = new MediumBlock(this)
            {
                PageId = TakePageId(),
            };
            _pages[block.PageId] = new ValuePage { MediumOwner = block };
            block.Node = _mediumAvailable.AddFirst(block);
            _ = Interlocked.Add(ref _committed, MediumBlockBytes);
            MediumBlocksCreated++;
        }

        var slot = BitOperations.TrailingZeroCount(block.Free);
        block.Free &= ~(1U << slot);
        if (block.Free != 0)
            return Region.ForMedium(block.PageId, slot, length);
        _mediumAvailable.Remove(block.Node!);
        block.Node = null;
        return Region.ForMedium(block.PageId, slot, length);
    }

    private long AllocationCharge(int length)
    {
        return length switch
        {
            _ when SizeClassTable.Medium(length) => _mediumAvailable.Count == 0 ? MediumBlockBytes : 0,
            _ when SizeClassTable.Paired(length) => _available.Count == 0 ? 2 * SlotWidth : 0,
            _ when length > _slabBytes => length,
            _ => FullSlotsBytes(SizeClassTable.Width(SizeClassTable.Class(length))),
        };
    }

    private int FullSlotsBytes(int width) => _slabBytes - (_slabBytes % width);

    private void Link(int id, int shift)
    {
        var old = _heads[shift];
        _pages[id].Next = old;
        _pages[id].Previous = -1;
        if (old >= 0)
            _pages[old].Previous = id;
        _heads[shift] = id;
    }

    private int NewPage(int length)
    {
        ReadGroup? group = null;
        byte[] bytes;
        const int start = 0;
        if (SizeClassTable.Paired(length))
        {
            var twin = _available.First?.Value;
            if (twin == null)
            {
                twin = _pool?.RentOrDefault() ?? _releasedPair?.Rent() ?? new Twin();
                twin.Available = _available.AddFirst(twin);
                _ = Interlocked.Add(ref _committed, 2 * SlotWidth);
                PinsMade++;
            }
            else
            {
                Reuses++;
            }

            var slot = BitOperations.TrailingZeroCount(uint.CreateTruncating(twin.FreeMask));
            twin.FreeMask &= ~(1 << slot);
            if (twin.FreeMask == 0)
            {
                _available.Remove(twin.Available!);
                twin.Available = null;
            }

            bytes = twin.Buffer;
            group = new ReadGroup(bytes) { Owner = twin, Slot = slot, Start = twin.Offset + (slot * SlotWidth) };
        }
        else
        {
            bytes = GC.AllocateUninitializedArray<byte>(length);
            _ = Interlocked.Add(ref _committed, bytes.Length);
        }

        var id = TakePageId();
        _pages[id] = new ValuePage
        {
            End = start,
            Used = length > _slabBytes ? length : 0,
            Buffer = bytes,
            Readers = group ?? (length >= 65536 ? new ReadGroup(bytes) : null),
            Free = -1,
            Next = -1,
            Previous = -1,
        };

        return id;
    }

    private long ReclaimableBytes(int length, Region previous, ReadGroup? old)
    {
        if (old?.Owner is { } twin)
            return !SizeClassTable.Paired(length) && twin.FreeMask != 0 && _available.Count == 1 ? 2 * SlotWidth : 0;

        var cannotReclaim = previous.Length <= _slabBytes || SizeClassTable.Medium(previous.Length) || old?.Idle == false;
        return cannotReclaim ? 0 : _pages[previous.Page].Buffer!.Length;
    }

    private void ReleasePair(Twin twin, ReadGroup readers)
    {
        readers.WaitForReaders();
        if (twin.FreeMask == 0)
            twin.Available = _available.AddFirst(twin);
        twin.FreeMask |= 1 << readers.Slot;
        if (twin.FreeMask != 3)
            return;
        _available.Remove(twin.Available!);
        twin.Available = null;
        _ = Interlocked.Add(ref _committed, -(2 * SlotWidth));
        if (twin.Slab != null)
            _pool!.Return(twin);
        else
            _releasedPair?.Return(twin);
    }

    private int TakePageId()
    {
        var id = _freePage;
        if (id >= 0)
        {
            _freePage = _pages[id].Next;
        }
        else
        {
            if (_pageCount == _pages.Length)
                Array.Resize(ref _pages, Math.Max(4, checked(_pageCount * 2)));
            id = _pageCount++;
        }

        return id;
    }

    private void Unlink(int id, int shift)
    {
        ref var p = ref _pages[id];
        if (p.Previous >= 0)
            _pages[p.Previous].Next = p.Next;
        else
            _heads[shift] = p.Next;
        if (p.Next >= 0)
            _pages[p.Next].Previous = p.Previous;
        p.Next = p.Previous = -1;
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly struct Region
    {
        internal readonly int Layout;
        internal readonly int Page;

        internal Region(int page, int offset, int length)
        {
            Debug.Assert(page >= 0 && length >= 0, "Region bounds must be non-negative.");
            Debug.Assert(
                length > PageBytes ? offset == 0 : offset >= 0 && offset <= PageBytes - length,
                "Region must fit its page or start at the beginning of a large allocation.");
            Page = page;
            Layout = length > PageBytes ? length | int.MinValue : (offset << 16) | length;
        }

        private Region(int page, int layout)
        {
            Page = page;
            Layout = layout;
        }

        internal int Length => Layout < 0 ? Layout & int.MaxValue : ushort.CreateTruncating(Layout);

        internal int Offset => Layout < 0 ? 0 : Layout >> 16;

        internal static Region ForMedium(int page, int slot, int length) => new(page, (slot << 16) | length);
    }

    private struct ValuePage
    {
        internal byte[]? Buffer;

        internal int End;

        internal int Free;

        internal MediumBlock? MediumOwner;

        internal int Next;

        internal int Previous;

        internal ReadGroup? Readers;

        internal int Used;
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly struct SparseTrim
    {
        private readonly ValueAllocator _arena;

        internal SparseTrim(ValueAllocator arena)
        {
            _arena = arena;
        }

        internal int Run(int limit)
        {
            if (_arena.PrivateFills != 0 || _arena._pool == null || limit == 0)
                return 0;
            var pairs = FindSparsePairs();
            var moved = 0;
            foreach (var (old, ids) in pairs)
            {
                var mask = (ids.First == 0 ? 1 : 0) | (ids.Second == 0 ? 2 : 0);
                if (mask != old.FreeMask)
                    throw new InvalidOperationException("Inconsistent pair occupancy");
                if (mask is 1 or 2)
                    TrimSingle(_arena._pool, old, ids);
                else
                    TrimPair(_arena._pool, old, ids, mask);
                if (++moved >= limit)
                    break;
            }

            return moved;
        }

        private Dictionary<Twin, (int First, int Second)> FindSparsePairs()
        {
            var pairs = new Dictionary<Twin, (int First, int Second)>();
            for (var i = 0; i < _arena._pageCount; i++)
            {
                var g = _arena._pages[i].Readers;
                if (g?.Owner is not { Slab: { } slab } twin || BitOperations.PopCount(Volatile.Read(ref slab.Free)) < 24)
                    continue;
                _ = pairs.TryGetValue(twin, out var ids);
                if (g.Slot == 0)
                    ids.First = i + 1;
                else
                    ids.Second = i + 1;
                pairs[twin] = ids;
            }

            return pairs;
        }

        private ReadGroup? Prepare(int pageId, Twin old, Twin next)
        {
            if (pageId == 0)
                return null;
            var reader = _arena._pages[pageId - 1].Readers!;
            reader.WaitForReaders();
            var slot = reader.Slot;
            old.Buffer.AsSpan(old.Offset + (slot * SlotWidth), SlotWidth).CopyTo(next.Buffer.AsSpan(slot * SlotWidth));
            return new ReadGroup(next.Buffer) { Owner = next, Slot = slot, Start = reader.Start - old.Offset };
        }

        private void TrimPair(PairPool pool, Twin old, (int First, int Second) ids, int mask)
        {
            var next = new Twin { FreeMask = mask };
            var first = Prepare(ids.First, old, next);
            var second = Prepare(ids.Second, old, next);
            if (first != null)
            {
                _arena._pages[ids.First - 1].Buffer = next.Buffer;
                _arena._pages[ids.First - 1].Readers = first;
            }

            if (second != null)
            {
                _arena._pages[ids.Second - 1].Buffer = next.Buffer;
                _arena._pages[ids.Second - 1].Readers = second;
            }

            if (old.Available is { } node)
            {
                node.Value = next;
                next.Available = node;
                old.Available = null;
            }

            pool.Return(old);
        }

        private void TrimSingle(PairPool pool, Twin old, (int First, int Second) ids)
        {
            var pageId = (ids.First == 0 ? ids.Second : ids.First) - 1;
            ref var page = ref _arena._pages[pageId];
            var prior = page.Readers!;
            prior.WaitForReaders();
            var length = page.Used;
            if (length < 65536 || length > SlotWidth)
                throw new InvalidOperationException("Invalid survivor capacity");
            var buffer = GC.AllocateUninitializedArray<byte>(length);
            var reader = new ReadGroup(buffer);
            prior.Bytes.AsSpan(prior.Start, length).CopyTo(buffer);
            _arena._available.Remove(old.Available!);
            old.Available = null;
            page.Buffer = buffer;
            page.Readers = reader;
            _ = Interlocked.Add(ref _arena._committed, length - (2 * SlotWidth));
            pool.Return(old);
        }
    }

    internal sealed class Extent : SafeHandle
    {
        private const int Bytes = 2 * 1024 * 1024;
        private const int Slots = 63;

        private readonly Lock _gate = new();

        private ulong _occupied;

        internal Extent(bool huge)
            : base(0, true)
        {
            var address = Mmap(0, Bytes, 3, 0x22, -1, 0);
            if (address == -1)
                throw new IOException("Extent mapping failed");
            SetHandle(address);
            _ = Madvise(address, Bytes, huge ? 14 : 15);
        }

        public override bool IsInvalid => handle == 0;

        internal nint Rent()
        {
            lock (_gate)
            {
                if (IsClosed || _occupied == (1UL << Slots) - 1)
                    return 0;
                var part = BitOperations.TrailingZeroCount(~_occupied);
                var added = false;
                DangerousAddRef(ref added);
                _occupied |= 1UL << part;
                return handle + (part * MediumBlockBytes);
            }
        }

        internal void Return(nint address)
        {
            lock (_gate)
            {
                _occupied &= ~(1UL << (int.CreateTruncating(address - handle) / MediumBlockBytes));
                if (_occupied == 0)
                {
                    Dispose();
                }
                else
                {
                    nint mask = Environment.SystemPageSize - 1;
                    nint lo = (address + mask) & ~mask, hi = (address + MediumBlockBytes) & ~mask;
                    if (hi > lo)
                        _ = Madvise(lo, nuint.CreateTruncating(hi - lo), 4);
                }

                DangerousRelease();
            }
        }

        protected override bool ReleaseHandle() => Munmap(handle, Bytes) == 0;

        [DllImport("libc", EntryPoint = "madvise")]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        private static extern int Madvise(nint address, nuint length, int advice);

        [DllImport("libc", EntryPoint = "mmap")]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        private static extern nint Mmap(nint address, nuint length, int protection, int flags, int fd, nint offset);

        [DllImport("libc", EntryPoint = "munmap")]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        private static extern int Munmap(nint address, nuint length);
    }

    internal sealed class PairPool
    {
        internal const int SlabBytes = 32 * 2 * SlotWidth;

        private readonly Func<bool> _acquire;

        private readonly LinkedList<Slab> _available = new();

        private readonly Lock _gate = new();

        private readonly bool _huge;

        private readonly int _maxSlabs;

        private readonly Action _release;

        private readonly Queue<WeakReference<Slab>> _retired = new();

        internal PairPool(long budget, bool huge, Func<bool> acquire, Action release)
        {
            _acquire = acquire;
            _release = release;
            _maxSlabs = int.CreateTruncating(budget / SlabBytes);
            _huge = huge;
        }

        internal static long Reserve(long budget) => budget >= 256L * 1024 * 1024 ? budget / 4 / SlabBytes * SlabBytes : 0;

        internal Twin? RentOrDefault()
        {
            lock (_gate)
            {
                var slab = _available.First?.Value ?? AcquireSlab();
                if (slab == null)
                    return null;

                var part = BitOperations.TrailingZeroCount(slab.Free);
                slab.Free &= ~(1U << part);
                if (slab.Free != 0)
                    return new Twin(slab, part);
                _available.Remove(slab.Node!);
                slab.Node = null;
                return new Twin(slab, part);
            }
        }

        internal void Return(Twin twin)
        {
            if (twin.Slab == null)
                return;
            lock (_gate)
            {
                var slab = twin.Slab;
                if (slab.Free == 0)
                    slab.Node = _available.AddFirst(slab);
                slab.Free |= 1U << twin.Part;
                if (slab.Free != uint.MaxValue)
                    return;
                if (OperatingSystem.IsLinux() && AdviseSlab(slab.Buffer, 8))
                {
                    if (_retired.Count >= _maxSlabs)
                        _ = _retired.Dequeue();
                    _retired.Enqueue(new WeakReference<Slab>(slab));
                }

                _available.Remove(slab.Node!);
                slab.Node = null;
                _release();
            }
        }

        private static bool AdviseSlab(byte[] buffer, int advice)
        {
            // Slab.Buffer belongs to the pinned object heap for its entire lifetime.
            var address = Marshal.UnsafeAddrOfPinnedArrayElement(buffer, 0);
            nint pageMask = Environment.SystemPageSize - 1;
            var low = (address + pageMask) & ~pageMask;
            var high = (address + SlabBytes) & ~pageMask;
            var applied = high > low && Madvise(low, nuint.CreateTruncating(high - low), advice) == 0;
            GC.KeepAlive(buffer);
            return applied;
        }

        [DllImport("libc", EntryPoint = "madvise", SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        private static extern int Madvise(nint address, nuint count, int advice);

        private Slab? AcquireSlab()
        {
            if (!_acquire())
                return null;
            try
            {
                Slab? slab = null;
                while (_retired.TryDequeue(out var reference))
                {
                    if (reference.TryGetTarget(out slab))
                        break;
                }

                slab ??= new Slab();
                if (OperatingSystem.IsLinux())
                    _ = AdviseSlab(slab.Buffer, _huge ? 14 : 15);
                slab.Node = _available.AddFirst(slab);
                return slab;
            }
            catch
            {
                _release();
                throw;
            }
        }

        internal sealed class Slab
        {
            private uint _free = uint.MaxValue;

            internal byte[] Buffer { get; } = GC.AllocateUninitializedArray<byte>(SlabBytes, true);

            internal ref uint Free => ref _free;

            internal LinkedListNode<Slab>? Node { get; set; }
        }
    }

    internal sealed class MediumMappings
    {
        private readonly Lock _gate = new();

        private readonly Queue<Extent> _ready = new();

        internal bool Huge { get; }

        internal (Extent Owner, nint Address) Rent()
        {
            lock (_gate)
            {
                while (_ready.TryPeek(out var current))
                {
                    var slot = current.Rent();
                    if (slot != 0)
                        return (current, slot);
                    _ = _ready.Dequeue();
                }
            }

            var created = new Extent(Huge);
            var first = created.Rent();
            Marshal.WriteByte(first, 0);
            lock (_gate)
                _ready.Enqueue(created);
            return (created, first);
        }
    }

    internal sealed class ReadGroup
    {
        /// <summary>The high bit asks the last reader to finish retirement or wake the writer.</summary>
        private const int Notify = int.MinValue;

        private ValueAllocator? _detachedOwner;

        private int _readers;

        private int _slot;

        internal ReadGroup(byte[] bytes)
        {
            Bytes = bytes;
        }

        internal byte[] Bytes { get; }

        internal bool Idle => (Volatile.Read(ref _readers) & int.MaxValue) == 0;

        internal Twin? Owner { get; set; }

        internal ref int Slot => ref _slot;

        internal int Start { get; set; }

        private object WaitGate => LazyInitializer.EnsureInitialized(ref field);

        internal void AlignValue(int prefix)
        {
            var owner = Owner;
            if (owner == null)
                return;

            // Owned read groups share a pinned twin buffer.
            var address = Marshal.UnsafeAddrOfPinnedArrayElement(Bytes, 0);
            var offset = owner.Offset + (Slot * SlotWidth);
            Start = offset + int.CreateTruncating(unchecked(0UL - ulong.CreateTruncating(address + offset + prefix)) & 63);
        }

        internal void Enter() => Interlocked.Increment(ref _readers);

        internal void EnterCopy() => Monitor.Enter(WaitGate);

        internal void Exit()
        {
            if (Interlocked.Decrement(ref _readers) != Notify)
                return;
            ValueAllocator? owner;
            lock (WaitGate)
            {
                if (!Idle)
                    return;
                owner = _detachedOwner;
                _detachedOwner = null;
                Monitor.Pulse(WaitGate);
            }

            if (owner == null)
                return;
            _ = Interlocked.Add(ref owner._committed, -Bytes.Length);
            owner._returned?.Invoke(owner._stripe);
        }

        internal void ExitCopy() => Monitor.Exit(WaitGate);

        internal bool Retire(ValueAllocator owner)
        {
            if (Idle)
                return false;
            lock (WaitGate)
            {
                if ((Interlocked.Or(ref _readers, Notify) & int.MaxValue) == 0)
                {
                    _ = Interlocked.And(ref _readers, int.MaxValue);
                    return false;
                }

                _detachedOwner = owner;
                return true;
            }
        }

        internal void WaitForCopy()
        {
            var gate = WaitGate;
            Monitor.Enter(gate);
            Monitor.Exit(gate);
        }

        internal void WaitForReaders()
        {
            if (Idle)
                return;
            lock (WaitGate)
            {
                _ = Interlocked.Or(ref _readers, Notify);
                while (!Idle)
                    _ = Monitor.Wait(WaitGate);
                _ = Interlocked.And(ref _readers, int.MaxValue);
            }
        }
    }

    internal sealed class ReleasedPair
    {
        internal const int Charge = (2 * SlotWidth) + 128;

        private Twin? _idle;

        internal Twin Rent() => Interlocked.Exchange(ref _idle, null) ?? new Twin();

        internal void Return(Twin pair) => Interlocked.CompareExchange(ref _idle, pair, null);
    }

    internal sealed class Twin
    {
        internal Twin(PairPool.Slab? slab = null, int part = 0)
        {
            Slab = slab;
            Part = part;
            Offset = part * 2 * SlotWidth;
            Buffer = slab?.Buffer ?? GC.AllocateUninitializedArray<byte>(2 * SlotWidth, true);
        }

        internal LinkedListNode<Twin>? Available { get; set; }

        internal byte[] Buffer { get; }

        internal int FreeMask { get; set; } = 3;

        internal int Offset { get; }

        internal int Part { get; }

        internal PairPool.Slab? Slab { get; }
    }

    private static class SizeClassTable
    {
        internal static int Class(int length) => length <= 256 ? (length - 1) / 8 : 32 + ((length - 257) / 64);

        internal static int[] CreateHeads()
        {
            var result = new int[92];
            Array.Fill(result, -1);
            return result;
        }

        internal static bool Medium(int length) => length is > 4096 and <= MediumWidth;

        internal static bool Paired(int length) => length is >= 65536 and <= 66048;

        internal static int Width(int cls) => cls < 32 ? (cls + 1) * 8 : 320 + ((cls - 32) * 64);
    }

    private sealed unsafe class MediumBlock : SafeHandle
    {
        private readonly Extent? _extent;

        private uint _free = MediumFreeMask;

        internal MediumBlock(ValueAllocator arena)
            : base(0, true)
        {
            if (OperatingSystem.IsLinux() && Environment.SystemPageSize == 4096)
            {
                var (owner, address) = arena._mediumMappings.Rent();
                _extent = owner;
                SetHandle(address);
            }
            else
            {
                SetHandle(new nint(NativeMemory.Alloc(MediumBlockBytes)));
            }

            GC.AddMemoryPressure(MediumBlockBytes);
        }

        public override bool IsInvalid => handle == 0;

        internal ref uint Free => ref _free;

        internal LinkedListNode<MediumBlock>? Node { get; set; }

        internal int PageId { get; set; }

        internal Span<byte> Slice(int offset, int length) => new((handle + offset).ToPointer(), length);

        protected override bool ReleaseHandle()
        {
            if (_extent == null)
                NativeMemory.Free(handle.ToPointer());
            else
                _extent.Return(handle);
            GC.RemoveMemoryPressure(MediumBlockBytes);
            return true;
        }
    }
}
