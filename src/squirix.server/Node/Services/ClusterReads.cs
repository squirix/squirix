using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

internal static class ClusterReads
{
    internal static async Task<T> ReadPageAsync<T>(
        this SquirixServer.ApplicationHandle handle,
        ClusterCollection collection,
        PageQuery query,
        Func<ClusterReadView, bool, T> project,
        CancellationToken token)
    {
        var view = await handle.ReadViewAsync(collection, query.ExpectedClusterId, query.RequireCatalogQuorum, query, token).ConfigureAwait(false);
        return project(view, query.RequireCatalogQuorum);
    }

    internal static async Task<ClusterReadView> ReadViewAsync(
        this SquirixServer.ApplicationHandle handle,
        ClusterCollection collection,
        Guid? expectedClusterId,
        bool confirmed,
        PageQuery? page,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (handle.FindPlacement() is not { } placement)
            return new ClusterReadView(ReadStatus.DynamicClusterDisabled);

        try
        {
            return await placement.ReadViewAsync(collection, expectedClusterId, confirmed, page, cancellationToken).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new ClusterReadView(ReadStatus.QuorumUnavailable);
        }
    }
}
