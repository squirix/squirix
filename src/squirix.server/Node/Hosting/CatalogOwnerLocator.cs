using System.Text;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Hosting;

/// <summary>Resolves a key against the committed slot map and any completed intervals of its current move.</summary>
internal sealed class CatalogOwnerLocator : INodeLocator
{
    private readonly CatalogHostState _catalog;

    internal CatalogOwnerLocator(CatalogHostState catalog)
    {
        _catalog = catalog;
    }

    public string GetOwner(string cacheName, string key)
    {
        var catalog = _catalog.Current;
        if (catalog is not { Slots: { } slots, Groups: { } groups })
            throw ServerOpContract.NoLeaderAuthority();

        var slot = RedisHashSlot.GetSlot(key);
        var move = CatalogTransferLedger.Find(catalog.Transfers, slot);
        var owner = move?.Cursor is { } bound && bound.IsAfter(HandoffBoundary.FromKey(cacheName, Encoding.UTF8.GetBytes(key)))
            ? move.Target
            : slots.Find(slot).GroupId;
        return groups.StorageIdFor(owner);
    }
}
