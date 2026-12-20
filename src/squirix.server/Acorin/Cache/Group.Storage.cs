using System;
using System.Text;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Cache;

internal readonly record struct StorageCell(ulong Hash, Guid Group, long Resident, long Backed);

internal readonly record struct StoragePage(int Pages, int Count, int Next);

internal sealed partial class Group<T>
{
    internal long StorageRevision => _store.Inventory?.MembershipRevision ?? -1;

    // Sample metadata only. Never resolve a reference, update eviction state, or wait behind a writer.
    internal bool TryReadStorage(int offset, int pages, Span<StorageCell> cells, out StoragePage result)
    {
        result = default;
        if (_store.Inventory == null || typeof(T) != typeof(SlotValue) || !_lock.TryEnter())
            return false;

        try
        {
            int index = offset >> SlotPageBase.IndexBits;
            int start = offset & (SlotPageBase.Capacity - 1);
            int count = 0;
            if (offset == 0)
                pages = _store.PageCount;

            // Skip released pages without holding the writer lock for an unbounded sparse directory.
            int bound = Math.Min(pages, index + cells.Length);
            while (index < bound && _store.StorageLimit(index) <= start)
            {
                index++;
                start = 0;
            }

            if (index < bound && _store.StoragePage(index) is { } page)
            {
                int occupied = _store.StorageLimit(index);
                int limit = Math.Min(occupied, start + cells.Length);
                for (int i = start; i < limit; i++)
                {
                    if (page.ReadIdentity(i) <= 0)
                        continue;

                    var payload = page.ReadPayload(i);
                    var (hash, length) = payload.MeasureKey();
                    var value = SlotPayload<T>.AsStored(SlotPayload<T>.Unpack(payload.Value));
                    long resident = (long)length + Encoding.UTF8.GetByteCount(payload.Key.Namespace);
                    int backed = value.IsReference ? page.BackedSize(i) : 0;
                    if (value.IsReference && backed <= 0)
                        return false;

                    if (!value.IsReference)
                        resident += value.EstimatedPayloadBytes;

                    cells[count++] = new StorageCell(hash, page.Origin(i).Group, resident, backed);
                }

                start = limit;
                if (start >= occupied)
                {
                    index++;
                    start = 0;
                }
            }

            result = new StoragePage(pages, count, index >= pages ? -1 : (index << SlotPageBase.IndexBits) + start);
            return true;
        }
        finally
        {
            _lock.Exit();
        }
    }
}
