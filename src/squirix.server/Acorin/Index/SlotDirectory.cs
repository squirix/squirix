using System;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Index;

/// <summary>Owns stable slots for cache metadata and the free list for released slots.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal sealed class SlotDirectory<T>
{
    private const int InitialPageSize = 16;
    private const int DeadlineBlockSize = 64;
    private SlotPage<T>?[] _pages = new SlotPage<T>[1];
    private PageSpace[] _space = new PageSpace[1];
    private int _pageCount;
    private int _available = -1;
    private int _spare = -1;
    private long _lastIdentity;

    internal int PageCount => _pageCount;

    internal SlotEnumerator<T> GetEnumerator() => new(_pages, _pageCount);

    internal int StorageLimit(int page) => _space[page].Used == 0 ? 0 : _space[page].Created;

    internal long? DeferredDeadline(int slot)
    {
        var offset = SlotPageBase.OffsetOf(slot);
        var encoded = _space[(slot - 1) >> SlotPageBase.IndexBits].Deadlines?[offset / DeadlineBlockSize]?[offset % DeadlineBlockSize] ?? 0;
        return encoded == 0 ? null : encoded - 1;
    }

    internal void SetDeferredDeadline(int slot, long? ticks)
    {
        var index = (slot - 1) >> SlotPageBase.IndexBits;
        var offset = SlotPageBase.OffsetOf(slot);
        ref var space = ref _space[index];
        if (ticks is not { } deadline)
        {
            space.ClearDeferredDeadline(offset);
            return;
        }

        var blocks = space.Deadlines;
        if (blocks == null)
        {
            blocks = new long[index == 0 ? 1 : SlotPageBase.Capacity / DeadlineBlockSize][];
            space = space with { Deadlines = blocks };
        }

        var block = blocks[offset / DeadlineBlockSize] ??= new long[index == 0 ? InitialPageSize : DeadlineBlockSize];

        // Zero means no saved deadline, including in a newly allocated block. UTC tick zero is valid.
        block[offset % DeadlineBlockSize] = deadline + 1;
    }

    internal SlotPage<T>? ReadPage(int slot) => Volatile.Read(ref Volatile.Read(ref _pages)[(slot - 1) >> SlotPageBase.IndexBits]);

    internal SlotPage<T> PageFor(int slot) => ReadPage(slot)!;

    internal CacheSlot<T> Add(SlotKey key, int hash, in CacheEntryRead<T> entry, EvictionNode<T>? policy, long? bytes, out int slot)
    {
        if (_available < 0)
            AppendPage();

        var index = _available;
        ref var space = ref _space[index];
        var page = _pages[index];
        if (page == null)
        {
            var length = index == 0 ? InitialPageSize : SlotPageBase.Capacity;
            page = new SlotPage<T>(length, _lastIdentity);
            _lastIdentity = checked(_lastIdentity + (2L * length));
            Volatile.Write(ref _pages[index], page);
        }

        // A recycled slot keeps the free-list link in its hash until the payload is ready.
        var offset = space.Free == 0 ? space.Created : space.Free - 1;
        slot = checked((index * SlotPageBase.Capacity) + offset + 1);
        var identity = page.NextIdentity(offset, ref _lastIdentity);
        ref var storedHash = ref page[offset];
        page.PrepareVersion(entry.Version);
        if (bytes is { } charge)
            page.SetCharge(offset, charge);
        page.PrepareMetadata(entry.ExpiresUtc, entry.Tags, policy);
        page.PrepareOrigin(entry.ReplicaOrigin.IsKnown, entry.InheritedVersion != null);
        page.StorePayload(offset, new SlotPayload<T>(key, entry.Value), space.Used + 1 == page.Length);
        space = space.Free == 0
            ? space with { Created = space.Created + 1, Used = space.Used + 1 }
            : space with { Free = storedHash, Used = space.Used + 1 };
        if (index == _spare)
            _spare = -1;
        if (space.Used == page.Length)
            _available = space.Next;

        storedHash = hash;
        page.SetVersion(offset, entry.Version);
        page.SetDeadline(offset, entry.ExpiresUtc);
        page.SetTags(offset, entry.Tags);
        page.SetOrigin(offset, entry.ReplicaOrigin, entry.InheritedVersion);
        page.SetPolicy(offset, policy);

        // Publish the identity last so readers cannot see a partially initialized occupant.
        page.PublishIdentity(offset, identity);
        return new CacheSlot<T>(page, slot, identity);
    }

    internal void Release(SlotPage<T> page, int offset, int slot)
    {
        var index = (slot - 1) >> SlotPageBase.IndexBits;
        ref var space = ref _space[index];
        space.ClearDeferredDeadline(offset);
        if (space.Used == page.Length)
        {
            space = space with { Next = _available };
            _available = index;
        }

        page[offset] = space.Free;
        space = space with { Free = offset + 1, Used = space.Used - 1 };
        if (space.Used != 0 || index == 0)
            return;

        // Keep one full-size empty page for churn. Other empty pages need only their directory entry.
        if (_spare < 0)
        {
            _spare = index;
            return;
        }

        Volatile.Write(ref _pages[index], null);
        space = new PageSpace(space.Next, 0, 0, 0, null);
    }

    private void AppendPage()
    {
        if (_pageCount == _pages.Length)
        {
            var grown = new SlotPage<T>[_pages.Length * 2];
            _pages.CopyTo(grown, 0);
            Array.Resize(ref _space, grown.Length);
            Volatile.Write(ref _pages, grown);
        }

        _available = _pageCount++;
        _space[_available] = new PageSpace(-1, 0, 0, 0, null);
    }

    /// <summary>Writer-owned links between non-full pages and free offsets within a page.</summary>
    /// <param name="Next">Next non-full page.</param>
    /// <param name="Free">First recycled slot, encoded as offset plus one.</param>
    /// <param name="Created">Number of offsets used at least once on this page.</param>
    /// <param name="Used">Number of current occupants.</param>
    /// <param name="Deadlines">Optional deferred deadlines, allocated in blocks.</param>
    [StructLayout(LayoutKind.Auto)]
    private readonly record struct PageSpace(int Next, int Free, int Created, int Used, long[]?[]? Deadlines)
    {
        internal void ClearDeferredDeadline(int offset)
        {
            if (Deadlines?[offset / DeadlineBlockSize] is { } block)
                block[offset % DeadlineBlockSize] = 0;
        }
    }
}
