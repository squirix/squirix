using System;
using System.Text;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Hosting;

/// <summary>Resolves a key against the committed slot map and any completed intervals of its current move.</summary>
internal sealed class CatalogOwnerLocator : INodeLocator, ISlotEpochAuthority
{
    private readonly CatalogHostState _catalog;

    internal CatalogOwnerLocator(CatalogHostState catalog)
    {
        _catalog = catalog;
    }

    public string GetOwner(string cacheName, string key)
    {
        if (_catalog.Current is not { Slots: not null, Groups: { } groups } catalog)
            throw ServerOpContract.NoLeaderAuthority();

        var (group, _) = Resolve(catalog, cacheName, key, RedisHashSlot.GetSlot(key));
        return groups.StorageIdFor(group);
    }

    public bool ServesAfter(string group, string cache, string key, int slot, ulong epoch)
    {
        if (_catalog.Current is not { Slots: not null, Groups: { } groups } catalog)
            return false;

        var (owner, currentEpoch) = Resolve(catalog, cache, key, slot);
        return currentEpoch > epoch && string.Equals(groups.StorageIdFor(owner), group, StringComparison.Ordinal);
    }

    private static (Guid Group, ulong Epoch) Resolve(CatalogCheckpoint catalog, string cache, string key, int slot)
    {
        var advertised = catalog.Slots!.Find(slot);
        var move = CatalogTransferLedger.Find(catalog.Transfers, slot);
        var owner = move?.Cursor is { } bound && bound.IsAfter(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(key))) ? move.Target : advertised.GroupId;
        return (owner, advertised.Epoch);
    }
}
