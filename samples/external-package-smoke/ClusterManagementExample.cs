using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server;

namespace Squirix.ExternalPackageSmoke;

internal static class ClusterManagementExample
{
    internal static async Task CheckStandaloneAsync(SquirixServer server, CancellationToken token)
    {
        var cluster = server.Cluster;
        var read = await cluster.GetSnapshotAsync(cancellationToken: token).ConfigureAwait(false);
        if (cluster.Capabilities.SupportsSnapshots || read.Status != ClusterReadStatus.DynamicClusterDisabled || read.Snapshot != null)
            throw new InvalidOperationException("The standalone smoke host unexpectedly exposed a dynamic catalog.");
    }

    internal static async Task<IReadOnlyList<ClusterMember>> ReadMembersAsync(SquirixServer server, Guid clusterId, CancellationToken token)
    {
        var members = new List<ClusterMember>(100);
        ClusterContinuation? next = null;
        do
        {
            var query = new ClusterPageQuery
            {
                ExpectedClusterId = clusterId,
                RequireCatalogQuorum = true,
                Limit = 100,
                Continuation = next,
            };
            var page = await server.Cluster.GetNodesAsync(query, token).ConfigureAwait(false);
            if (!page.IsSuccess)
                throw new InvalidOperationException($"Discard this partial list and restart the read. Status {page.Status:G}.");

            members.AddRange(page.Members);
            next = page.Continuation;
        }
        while (next != null);

        return members;
    }

    internal static async Task<ClusterSnapshot> RefreshOnChangeAsync(SquirixServer server, ClusterSnapshot snapshot, CancellationToken token)
    {
        var watch = new ClusterWatchQuery { Cursor = snapshot.EventCursor };
        var events = server.Cluster.WatchAsync(watch, token).GetAsyncEnumerator(token);
        await using var lifetime = events.ConfigureAwait(false);
        if (!await events.MoveNextAsync().ConfigureAwait(false))
            throw new InvalidOperationException("The event stream ended. Start from a fresh snapshot.");

        // Both a normal invalidation and ResyncRequired call for a new snapshot here.
        var query = new ClusterSnapshotQuery { ExpectedClusterId = snapshot.Topology.ClusterId };
        var fresh = await server.Cluster.GetSnapshotAsync(query, token).ConfigureAwait(false);
        return fresh.IsSuccess ? fresh.Snapshot : throw new InvalidOperationException($"Refresh after {events.Current.Kind:G} failed with {fresh.Status:G}.");
    }

    internal static Task<ClusterOperationResult> ReadOperationAsync(SquirixServer server, ClusterOperation operation, CancellationToken token)
    {
        var query = new ClusterOperationQuery
        {
            ExpectedClusterId = operation.ClusterId,
            OperationRef = operation.OperationRef,
            RequireCatalogQuorum = true,
        };
        return server.Cluster.GetOperationAsync(query, token);
    }
}
