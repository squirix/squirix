using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Response = Squirix.Server.Networking.Management.NativeManagementEndpoint.Response;

namespace Squirix.Server.Node.Hosting;

internal sealed partial class ClusterHttpReads
{
    private static readonly TimeSpan FrameTimeout = TimeSpan.FromSeconds(10);
    private static readonly ReadOnlyMemory<byte> Headers = Encoding.ASCII.GetBytes(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n: connected\n\n");

    private static readonly ReadOnlyMemory<byte> Heartbeat = Encoding.ASCII.GetBytes(": heartbeat\n\n");
    private int _streams;

    internal async Task<Response?> StreamAsync(Stream stream, string? query, string? lastId, string? bearer, CancellationToken token)
    {
        if (string.IsNullOrEmpty(bearer) || bearer.AsSpan().ContainsAny(' ', '\t'))
            return ClusterHttpResponse.Error("401 Unauthorized", "authenticationRequired");

        var active = Interlocked.Increment(ref _streams);
        try
        {
            if (active > 8)
                return ClusterHttpResponse.Error("429 Too Many Requests", "overloaded");

            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(FrameTimeout);
            var access = await AuthorizeAsync(bearer, deadline.Token).ConfigureAwait(false);
            if (access == ClusterReadAccess.Unauthenticated)
                return ClusterHttpResponse.Error("401 Unauthorized", "authenticationRequired");
            if (access is not (ClusterReadAccess.Read or ClusterReadAccess.ReadWithAddresses))
                return ClusterHttpResponse.Error("403 Forbidden", "forbidden");

            var request = ClusterHttpQuery.ParseEvents(query, lastId, out var cluster);
            if (request == null)
                return ClusterHttpResponse.Error("400 Bad Request", "invalidCursor");
            if (cluster != null && cluster != _catalog.Manifest.ClusterId)
                return ClusterHttpResponse.Error("409 Conflict", "clusterMismatch");

            var status = _worker.Events.Log.ReadNext(request.Cursor, out _, out var foreign);
            if (foreign)
                return ClusterHttpResponse.Error("409 Conflict", "cursorSourceChanged");
            if (status == ClusterEventLog.ReadStatus.InvalidCursor)
                return ClusterHttpResponse.Error("400 Bad Request", "invalidCursor");
            if (status == ClusterEventLog.ReadStatus.ResyncRequired)
                return ClusterHttpResponse.Error("410 Gone", "cursorExpired");

            await stream.WriteAsync(Headers, deadline.Token).ConfigureAwait(false);
            deadline.CancelAfter(Timeout.InfiniteTimeSpan);
            await PumpAsync(stream, request.Cursor, bearer, deadline).ConfigureAwait(false);
            return null;
        }
        finally
        {
            _ = Interlocked.Decrement(ref _streams);
        }
    }

    private static ReadOnlyMemory<byte> Frame(ClusterEvent item)
    {
        var name = JsonNamingPolicy.CamelCase.ConvertName(Enum.GetName(item.Kind)!);
        var data = JsonSerializer.Serialize(item, ClusterJsonContext.Default.ClusterEvent);
        return Encoding.UTF8.GetBytes($"id: {item.Cursor}\nevent: {name}\ndata: {data}\n\n");
    }

    private static async Task MonitorDisconnectAsync(Stream stream, CancellationTokenSource lifetime)
    {
        try
        {
            // A stream occupies the connection exclusively. EOF or further request bytes end it.
            _ = await stream.ReadAsync(new byte[1], lifetime.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested)
        {
            // The producer ended the subscription and interrupted the idle read.
        }
        finally
        {
            await lifetime.CancelAsync().ConfigureAwait(false);
        }
    }

    private static async Task WaitAsync(ClusterEventLog log, string cursor, CancellationToken token)
    {
        using var heartbeat = CancellationTokenSource.CreateLinkedTokenSource(token);
        heartbeat.CancelAfter(FrameTimeout);
        try
        {
            await log.WaitForChangeAsync(cursor, heartbeat.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (heartbeat.IsCancellationRequested && !token.IsCancellationRequested)
        {
            // Revalidate access and write a heartbeat if the reader is still caught up.
        }
    }

    private async Task PumpAsync(Stream stream, string cursor, string bearer, CancellationTokenSource lifetime)
    {
        var monitor = MonitorDisconnectAsync(stream, lifetime);
        var log = _worker.Events.Log;
        try
        {
            while (!lifetime.IsCancellationRequested)
            {
                await WaitAsync(log, cursor, lifetime.Token).ConfigureAwait(false);
                lifetime.CancelAfter(FrameTimeout);
                var access = await AuthorizeAsync(bearer, lifetime.Token).ConfigureAwait(false);
                if (access is not (ClusterReadAccess.Read or ClusterReadAccess.ReadWithAddresses))
                    return;

                var status = log.ReadNext(cursor, out var entry);
                var bytes = status == ClusterEventLog.ReadStatus.CaughtUp ? Heartbeat : Frame(_worker.Events.Project(entry));
                await stream.WriteAsync(bytes, lifetime.Token).ConfigureAwait(false);
                lifetime.CancelAfter(Timeout.InfiniteTimeSpan);
                if (entry != null)
                    cursor = entry.Cursor;
                else if (status != ClusterEventLog.ReadStatus.CaughtUp)
                    return;
            }
        }
        finally
        {
            await lifetime.CancelAsync().ConfigureAwait(false);
            await monitor.ConfigureAwait(false);
        }
    }
}
