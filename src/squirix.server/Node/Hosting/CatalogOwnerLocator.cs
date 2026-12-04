using Squirix.Server.Cluster;
using Squirix.Server.Errors;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Hosting;

/// <summary>Resolves a user key against the immutable committed slot map.</summary>
internal sealed class CatalogOwnerLocator : INodeLocator
{
    private readonly CatalogHostState _catalog;

    internal CatalogOwnerLocator(CatalogHostState catalog)
    {
        _catalog = catalog;
    }

    public string GetOwner(string cacheName, string key)
    {
        var catalog = _catalog.State?.Current;
        return catalog is { Slots: { } slots, Groups: { } groups }
            ? groups.StorageIdFor(slots.Find(RedisHashSlot.GetSlot(key)).GroupId)
            : throw ServerOpContract.NoLeaderAuthority();
    }
}
