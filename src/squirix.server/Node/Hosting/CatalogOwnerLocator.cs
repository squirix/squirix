using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Node.Hosting;

/// <summary>Resolves a key against the committed range map and any completed intervals of its current move.</summary>
internal sealed class CatalogOwnerLocator : INodeLocator
{
    private readonly CatalogHostState _catalog;

    internal CatalogOwnerLocator(CatalogHostState catalog)
    {
        _catalog = catalog;
    }

    public string GetOwner(string cacheName, string key) => _catalog.Serving is { } view
        ? ResolveOwner(view, cacheName, key)
        : throw new ServerCallException(FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable);

    internal static string ResolveOwner(CatalogCheckpoint? current, string cacheName, string key) =>
        current?.Ranges != null && NativeRangeAuthority.TryResolve(current, cacheName, key, out var owner) ? owner.Placement.StorageId : throw ServerOpContract.NoLeaderAuthority();
}
