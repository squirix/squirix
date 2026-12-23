using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Node.App;

internal sealed class AcorinStorageReader
{
    private readonly NodeCache<SlotValue>.InventoryTraversal _inventory;

    internal AcorinStorageReader(NodeCache<SlotValue> cache)
    {
        _inventory = cache.Inventory;
    }

    internal int PartitionCount => _inventory.PartitionCount;

    internal long StorageRevision(int partition) => _inventory.StorageRevision(partition);

    internal bool TryReadStorage(int partition, int offset, int pages, ref AcorinStoragePage page) =>
        page.Read(_inventory, partition, offset, pages);
}
