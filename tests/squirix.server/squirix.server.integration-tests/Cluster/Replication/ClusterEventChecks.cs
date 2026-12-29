using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

internal static class ClusterEventChecks
{
    private static readonly TimeSpan WatchTimeout = TimeSpan.FromSeconds(5);

    internal static async Task VerifyWatchShutdownAsync(SquirixServer server, ClusterEventSource events, CancellationToken token)
    {
        var query = events.Log.Capture();
        await using var reader = server.Cluster.WatchAsync(query, token).GetAsyncEnumerator(token);
        var pending = ConsumeAsync(reader);
        await server.DisposeAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, WatchTimeout, TimeProvider.System, token);
    }

    internal static async Task VerifyWatchLimitAsync(Clustering.Cluster cluster, ClusterEventLog log, CancellationToken token)
    {
        var query = log.Capture();
        log.Publish(new ClusterObservation(EventKind.PolicyChanged, 101));
        var readers = new List<IAsyncEnumerator<ChangeEvent>>();
        try
        {
            for (var i = 0; i < 32; i++)
            {
                var reader = cluster.WatchAsync(query, token).GetAsyncEnumerator(token);
                readers.Add(reader);
                _ = await Assert.That(await reader.MoveNextAsync()).IsTrue();
            }

            await using var excess = cluster.WatchAsync(query, token).GetAsyncEnumerator(token);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, bool>(excess.MoveNextAsync(), WatchTimeout, TimeProvider.System, token);
            for (var i = 0; i <= ClusterEventLog.Capacity; i++)
                log.Publish(new ClusterObservation(EventKind.CatalogChanged, 102));

            _ = await Assert.That(await readers[0].MoveNextAsync()).IsTrue();
            _ = await Assert.That(readers[0].Current.Kind).IsEqualTo(EventKind.ResyncRequired);
            _ = await Assert.That(readers[0].Current.Cursor).IsNull();
            _ = await Assert.That(await readers[0].MoveNextAsync()).IsFalse();
        }
        finally
        {
            foreach (var reader in readers)
                await reader.DisposeAsync();
        }

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        await using var waiting = cluster.WatchAsync(log.Capture(), cancel.Token).GetAsyncEnumerator(cancel.Token);
        var move = waiting.MoveNextAsync();
        await cancel.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(move, WatchTimeout, TimeProvider.System, token);
    }

    private static async Task ConsumeAsync(IAsyncEnumerator<ChangeEvent> reader)
    {
        while (await reader.MoveNextAsync())
        {
            if (reader.Current.Kind == EventKind.ResyncRequired)
                throw new InvalidOperationException("The live reader lost its position during shutdown.");
        }
    }
}
