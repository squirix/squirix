using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

internal sealed class ClusterEventChecks
{
    private static readonly TimeSpan WatchTimeout = TimeSpan.FromSeconds(5);
    private readonly Func<Uri, string, string?, HttpStatusCode, CancellationToken, Task<JsonElement>> _get;
    private readonly HttpClient _client;
    private readonly ClusterReadAuthorizer _authorize;
    private readonly TaskCompletionSource _blocked = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _resume = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _limitedChecks;
    private int _slowChecks;

    internal ClusterEventChecks(
        HttpClient client,
        Func<Uri, string, string?, HttpStatusCode, CancellationToken, Task<JsonElement>> get,
        ClusterReadAuthorizer authorize)
    {
        _authorize = authorize;
        _client = client;
        _get = get;
    }

    internal static async Task VerifyWatchShutdownAsync(SquirixServer server, ClusterEventSource events, CancellationToken token)
    {
        var query = new ClusterWatchQuery { Cursor = events.Log.Capture() };
        await using var reader = server.Cluster.WatchAsync(query, token).GetAsyncEnumerator(token);
        var pending = ConsumeAsync(reader);
        await server.DisposeAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, WatchTimeout, TimeProvider.System, token);
    }

    internal async ValueTask<ClusterReadAccess> AuthorizeAsync(Guid clusterId, string bearer, CancellationToken token)
    {
        if (bearer.Equals("limited", StringComparison.Ordinal))
            return Interlocked.Increment(ref _limitedChecks) == 1 ? ClusterReadAccess.Read : ClusterReadAccess.Unauthenticated;
        if (!bearer.Equals("slow", StringComparison.Ordinal))
            return await _authorize(clusterId, bearer, token);

        if (Interlocked.Increment(ref _slowChecks) > 1)
        {
            _ = _blocked.TrySetResult();
            await _resume.Task.WaitAsync(token);
        }

        return ClusterReadAccess.Read;
    }

    internal async Task VerifyEventsAsync(SquirixServer a, SquirixServer b, ClusterEventSource events, CancellationToken token)
    {
        var uri = a.ManagementUri;
        var log = events.Log;
        var snapshot = await a.Cluster.GetSnapshotAsync(cancellationToken: token);
        var cursor = snapshot.Snapshot!.EventCursor;
        _ = await Assert.That(a.Cluster.Capabilities.SupportsEvents).IsTrue();
        var path = "events?cursor=" + cursor;
        _ = await _get(b.ManagementUri, path, "reader", HttpStatusCode.NotFound, token);
        _ = await _get(uri, path, null, HttpStatusCode.Unauthorized, token);
        _ = await _get(uri, path, "expired", HttpStatusCode.Unauthorized, token);
        _ = await _get(uri, path, "monitor", HttpStatusCode.Forbidden, token);
        _ = await _get(uri, "events?cursor=bad", "reader", HttpStatusCode.BadRequest, token);
        var other = await b.Cluster.GetSnapshotAsync(cancellationToken: token);
        _ = await _get(uri, "events?cursor=" + other.Snapshot!.EventCursor, "reader", HttpStatusCode.Conflict, token);
        using var conflict = await OpenAsync(uri, path, "reader", "other", token);
        _ = await Assert.That(conflict.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await VerifyStreamLimitAsync(uri, log, token);
        await VerifyReplayOverHttpAsync(a, log, token);
        await VerifyOverflowAsync(uri, log, token);
        await VerifyWatchLimitAsync(a.Cluster, log, token);
        _ = await _get(uri, path, "reader", HttpStatusCode.Gone, token);
    }

    private static async Task ConsumeAsync(IAsyncEnumerator<ClusterEvent> reader)
    {
        while (await reader.MoveNextAsync())
        {
            if (reader.Current.Kind == ClusterEventKind.ResyncRequired)
                throw new InvalidOperationException("The live reader lost its position during shutdown.");
        }
    }

    private static async Task VerifyWatchLimitAsync(ClusterManagement cluster, ClusterEventLog log, CancellationToken token)
    {
        var query = new ClusterWatchQuery { Cursor = log.Capture() };
        log.Publish(new ClusterObservation(ClusterEventKind.PolicyChanged, 101));
        var readers = new List<IAsyncEnumerator<ClusterEvent>>();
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
                log.Publish(new ClusterObservation(ClusterEventKind.CatalogChanged, 102));

            _ = await Assert.That(await readers[0].MoveNextAsync()).IsTrue();
            _ = await Assert.That(readers[0].Current.Kind).IsEqualTo(ClusterEventKind.ResyncRequired);
            _ = await Assert.That(readers[0].Current.Cursor).IsNull();
            _ = await Assert.That(await readers[0].MoveNextAsync()).IsFalse();
        }
        finally
        {
            foreach (var reader in readers)
                await reader.DisposeAsync();
        }

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        await using var waiting = cluster.WatchAsync(new ClusterWatchQuery { Cursor = log.Capture() }, cancel.Token).GetAsyncEnumerator(cancel.Token);
        var move = waiting.MoveNextAsync();
        await cancel.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(move, WatchTimeout, TimeProvider.System, token);
    }

    private async Task VerifyOverflowAsync(Uri uri, ClusterEventLog log, CancellationToken token)
    {
        using var slow = await OpenAsync(uri, "events", "slow", log.Capture(), token);
        _ = await Assert.That(slow.StatusCode).IsEqualTo(HttpStatusCode.OK);
        try
        {
            log.Publish(new ClusterObservation(ClusterEventKind.CatalogChanged, 1));
            await _blocked.Task.WaitAsync(WatchTimeout, TimeProvider.System, token);
            for (var i = 0; i < ClusterEventLog.Capacity; i++)
                log.Publish(new ClusterObservation(ClusterEventKind.CatalogChanged, 2));

            using var live = await OpenAsync(uri, "events", "reader", log.Capture(), token);
            _ = await Assert.That(live.StatusCode).IsEqualTo(HttpStatusCode.OK);
            log.Publish(new ClusterObservation(ClusterEventKind.GroupReady, 3));
            using var lines = new StreamReader(await live.Content.ReadAsStreamAsync(token));
            _ = await lines.ReadLineAsync(token);
            _ = await lines.ReadLineAsync(token);
            _ = await lines.ReadLineAsync(token);
            _ = await Assert.That(await lines.ReadLineAsync(token)).IsEqualTo("event: groupReady");
        }
        finally
        {
            _ = _resume.TrySetResult();
        }

        var body = await slow.Content.ReadAsStringAsync(token);
        _ = await Assert.That(body).Contains("id: \nevent: resyncRequired\n");
        _ = await Assert.That(body).DoesNotContain("event: catalogChanged");
    }

    private async Task VerifyStreamLimitAsync(Uri uri, ClusterEventLog log, CancellationToken token)
    {
        var path = "events?cursor=" + log.Capture();
        var streams = new List<HttpResponseMessage>();
        try
        {
            for (var i = 0; i < 8; i++)
            {
                var response = await OpenAsync(uri, path, "reader", null, token);
                streams.Add(response);
                _ = await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
                _ = await Assert.That(response.Content.Headers.ContentType!.MediaType).IsEqualTo("text/event-stream");
            }

            _ = await _get(uri, path, "reader", HttpStatusCode.TooManyRequests, token);
            _ = await _get(uri, "snapshot", "reader", HttpStatusCode.OK, token);
            using var reader = new StreamReader(await streams[0].Content.ReadAsStreamAsync(token));
            _ = await Assert.That(await reader.ReadLineAsync(token)).IsEqualTo(": connected");
            while (await reader.ReadLineAsync(token) is { } line)
            {
                if (line.Equals(": heartbeat", StringComparison.Ordinal))
                    return;
            }

            throw new EndOfStreamException("The listener closed before the first idle heartbeat.");
        }
        finally
        {
            for (var i = 0; i < streams.Count; i++)
                streams[i].Dispose();
        }
    }

    private async Task VerifyReplayOverHttpAsync(SquirixServer server, ClusterEventLog log, CancellationToken token)
    {
        var uri = server.ManagementUri;
        using var limited = await OpenAsync(uri, "events", "limited", log.Capture(), token);
        _ = await Assert.That(limited.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var cursor = log.Capture();
        var query = new ClusterWatchQuery { Cursor = cursor };
        await using var reader = server.Cluster.WatchAsync(query, token).GetAsyncEnumerator(token);
        var move = reader.MoveNextAsync();
        log.Publish(new ClusterObservation(ClusterEventKind.PolicyChanged, ulong.MaxValue));
        _ = await Assert.That(await move).IsTrue();
        var item = reader.Current;
        _ = await Assert.That(item.Kind).IsEqualTo(ClusterEventKind.PolicyChanged);
        _ = await Assert.That(item.ReportingNodeId).IsEqualTo("n1");
        _ = await Assert.That(await limited.Content.ReadAsStringAsync(token)).IsEqualTo(": connected\n\n");
        using var response = await OpenAsync(uri, "events", "reader", cursor, token);
        _ = await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        using var lines = new StreamReader(await response.Content.ReadAsStreamAsync(token));
        _ = await Assert.That(await lines.ReadLineAsync(token)).IsEqualTo(": connected");
        _ = await Assert.That(await lines.ReadLineAsync(token)).IsEqualTo(string.Empty);
        _ = await Assert.That(await lines.ReadLineAsync(token)).IsEqualTo("id: " + item.Cursor);
        _ = await Assert.That(await lines.ReadLineAsync(token)).IsEqualTo("event: policyChanged");
        var data = await lines.ReadLineAsync(token);
        using var document = JsonDocument.Parse(data![6..]);
        _ = await Assert.That(document.RootElement.GetProperty("cursor").GetString()).IsEqualTo(item.Cursor);
        _ = await Assert.That(document.RootElement.GetProperty("catalogRevision").GetString()).IsEqualTo("18446744073709551615");
    }

    private async Task<HttpResponseMessage> OpenAsync(Uri uri, string path, string bearer, string? lastId, CancellationToken token)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(uri, "/cluster/v1/" + path));
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearer);
        if (lastId != null)
            request.Headers.Add("Last-Event-ID", lastId);

        return await _client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token);
    }
}
