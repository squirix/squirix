using System;
using System.Text;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Cache;

internal sealed partial class Group<T>
{
    internal long StorageRevision => _store.Inventory?.MembershipRevision ?? -1;

    internal async ValueTask<(long? Member, long Version, bool Expiring, int Free)> InspectCapacityAsync(SlotKey key)
    {
        // A stalled backing write may own this lock. Do not block the submitting connection inline.
        if (!_lock.TryEnter())
        {
            await Task.Yield();
            _lock.Enter();
        }

        try
        {
            return _store.TryGetLocked(key, out var slot)
                ? (slot.Identity, slot.Version, slot.ExpiresUtc != null, 0)
                : (null, 0, false, _eviction.FreeSlots(key));
        }
        finally
        {
            _lock.Exit();
        }
    }

    /// <summary>Samples metadata without resolving references, updating eviction state or waiting for writers.</summary>
    /// <param name="offset">The starting offset.</param>
    /// <param name="pages">The number of pages to inspect.</param>
    /// <param name="cells">The destination for storage observations.</param>
    /// <param name="result">The resulting observation.</param>
    /// <returns>Whether the requested storage sample was read.</returns>
    internal bool TryReadStorage(int offset, int pages, Span<StorageCell> cells, out StoragePage result)
    {
        result = default;
        if (_store.Inventory == null || typeof(T) != typeof(SlotValue) || !_lock.TryEnter())
            return false;

        try
        {
            var index = offset >> SlotPageBase.IndexBits;
            var start = offset & (SlotPageBase.Capacity - 1);
            var count = 0;
            if (offset == 0)
                pages = _store.PageCount;

            // Skip released pages without holding the writer lock for an unbounded sparse directory.
            var bound = Math.Min(pages, index + cells.Length);
            while (index < bound)
            {
                var page = _store.StoragePage(index, out var occupied);
                if (occupied <= start)
                {
                    index++;
                    start = 0;
                    continue;
                }

                if (page == null)
                    break;

                var limit = Math.Min(occupied, start + cells.Length);
                if (!TryCopyCells(page, start, limit, cells, out count))
                    return false;

                start = limit;
                if (start >= occupied)
                {
                    index++;
                    start = 0;
                }

                break;
            }

            result = new StoragePage(pages, count, index >= pages ? -1 : (index << SlotPageBase.IndexBits) + start);
            return true;
        }
        finally
        {
            _lock.Exit();
        }
    }

    private static bool TryCopyCells(SlotPage<T> page, int start, int limit, Span<StorageCell> cells, out int count)
    {
        count = 0;
        for (var i = start; i < limit; i++)
        {
            if (page.ReadIdentity(i) <= 0)
                continue;

            var payload = page.ReadPayload(i);
            var (hash, length) = payload.MeasureKey();
            var value = SlotPayload<T>.AsStored(SlotPayload<T>.Unpack(payload.Value));
            long resident = length;
            resident += Encoding.UTF8.GetByteCount(payload.Key.Namespace);
            var backed = value.IsReference ? page.BackedSize(i) : 0;
            if (value.IsReference && backed <= 0)
                return false;

            if (!value.IsReference)
                resident += value.EstimatedPayloadBytes;

            cells[count++] = new StorageCell(hash, page.Origin(i).Group, resident, backed);
        }

        return true;
    }
}
