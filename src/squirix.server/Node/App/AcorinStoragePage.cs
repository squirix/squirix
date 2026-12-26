using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Node.App;

/// <summary>Reusable stack buffer for one physical page of storage accounting data.</summary>
[StructLayout(LayoutKind.Auto)]
internal ref struct AcorinStoragePage
{
    private Cells _cells;
    private StoragePage _page;

    public AcorinStoragePage()
    {
        _cells = default;
    }

    internal readonly int Count => _page.Count;

    internal readonly int Next => _page.Next;

    internal readonly int Pages => _page.Pages;

    internal readonly (ulong Hash, Guid Group, long Resident, long Backed) this[int index]
    {
        get
        {
            ref readonly var cell = ref _cells[index];
            return (cell.Hash, cell.Group, cell.Resident, cell.Backed);
        }
    }

    internal bool Read(NodeCache<SlotValue>.InventoryTraversal inventory, int partition, int offset, int pages) =>
        inventory.TryReadStorage(partition, offset, pages, _cells, out _page);

    [InlineArray(64)]
    private struct Cells
    {
        private StorageCell _first;
    }
}
