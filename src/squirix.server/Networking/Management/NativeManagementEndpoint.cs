using System;
using System.Buffers;
using System.Collections.Frozen;
using System.Globalization;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Rest;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Observability.Metrics;
using Squirix.Server.Runtime.Diagnostics;

namespace Squirix.Server.Networking.Management;

/// <summary>Serves health and metrics requests on the dedicated management listener.</summary>
internal sealed class NativeManagementEndpoint
{
    /// <summary>Stable category used by existing operator log filters.</summary>
    internal const string LogCategory = "Squirix.Server.Adapters.Endpoint.NativeManagementEndpoint";

    internal static readonly FrozenSet<string> Probes = new[] { "/health", "/health/live", "/health/ready", "/health/ready/details" }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);
    private const string JsonContentType = "application/json; charset=utf-8";

    private const int MaxHeaderBytes = 16 * 1024;

    private const string OkStatus = "200 OK";
    private const string TextContentType = "text/plain";

    private static readonly ReadOnlyMemory<byte> CompatibilityHealthBody = Encoding.UTF8.GetBytes("\"OK\"");
    private static readonly ReadOnlyMemory<byte> DegradedBody = Encoding.UTF8.GetBytes(nameof(ReadinessStatus.Degraded));
    private static readonly ReadOnlyMemory<byte> HealthyBody = Encoding.UTF8.GetBytes(nameof(ReadinessStatus.Healthy));

    private static readonly SearchValues<char> InvalidHostCharacters = SearchValues.Create(" \t\r\n/\\?#@");

    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(10);
    private static readonly ReadOnlyMemory<byte> UnhealthyBody = Encoding.UTF8.GetBytes(nameof(ReadinessStatus.Unhealthy));
    private readonly Func<string, CancellationToken, ValueTask<bool>> _authenticateBearer;

    private readonly Func<string, string?, string?, CancellationToken, ValueTask<Response>>? _cluster;
    private readonly Func<NativeClusterCommand, Stream, CancellationToken, ValueTask<Response>>? _commands;
    private readonly IServerLogger<NativeManagementEndpoint> _logger;
    private readonly MonitoringApiKey? _monitoringKey;
    private readonly PairingStore? _pairing;
    private readonly IServiceProvider _services;

    internal NativeManagementEndpoint(
        IServiceProvider services,
        Func<string, CancellationToken, ValueTask<bool>> authenticateBearer,
        IServerLogger<NativeManagementEndpoint> logger,
        MonitoringApiKey? monitoringKey = null,
        PairingStore? pairing = null,
        Func<string, string?, string?, CancellationToken, ValueTask<Response>>? cluster = null,
        Func<NativeClusterCommand, Stream, CancellationToken, ValueTask<Response>>? commands = null)
    {
        _cluster = cluster;
        _commands = commands;
        _services = services;
        _pairing = pairing;
        _monitoringKey = monitoringKey;
        _logger = logger;
        _authenticateBearer = authenticateBearer;
    }

    internal Func<Stream, string?, string?, string?, CancellationToken, Task<Response?>>? StreamEvents { get; init; }

    internal ValueTask<bool> CanAccessDetailsAsync(IPAddress? remote, string? bearer, CancellationToken cancellationToken, string? apiKey = null)
    {
        if (apiKey != null && AuthenticatePairing(apiKey))
            return ValueTask.FromResult(true);
        if (_monitoringKey != null && apiKey != null && _monitoringKey.Matches(apiKey))
            return ValueTask.FromResult(true);
        if (remote?.IsIPv4MappedToIPv6 == true)
            remote = remote.MapToIPv4();
        var loopback = remote != null && IPAddress.IsLoopback(remote);
        return !loopback && !string.IsNullOrEmpty(bearer) ? _authenticateBearer(bearer, cancellationToken) : ValueTask.FromResult(loopback);
    }

    internal async Task ServeAsync(Stream stream, IPEndPoint remote, CancellationToken graceful, CancellationToken abort)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(graceful, abort);
        timeout.CancelAfter(RequestTimeout);
        var token = timeout.Token;
        var parsed = await ReadRequestAsync(stream, token).ConfigureAwait(false);
        if (parsed.Response is { } responseOnly)
        {
            await WriteAsync(stream, responseOnly, false, token).ConfigureAwait(false);
            if (responseOnly.DrainBytes > 0)
                await DrainAsync(stream, responseOnly.DrainBytes, token).ConfigureAwait(false);

            return;
        }

        if (parsed.Request is not { } request)
            return;
        LogRequest(_logger, request.Path.StartsWith("/cluster/", StringComparison.Ordinal) ? "/cluster/" : request.Path);
        if (StreamEvents != null && request.Path.Equals("/cluster/v1/events", StringComparison.Ordinal))
        {
            await request.ServeEventsAsync(stream, this, timeout).ConfigureAwait(false);
            return;
        }

        var response = request.Path.StartsWith("/cluster/", StringComparison.Ordinal)
            ? await ReadClusterAsync(in request, token).ConfigureAwait(false)
            : await ExecuteAsync(request, remote.Address, token).ConfigureAwait(false);
        await WriteAsync(stream, response, request.Head, token).ConfigureAwait(false);
    }

    private static async Task DrainAsync(Stream stream, int remaining, CancellationToken token)
    {
        // Closing with unread TLS records can reset the connection before the client receives the rejection.
        var buffer = ArrayPool<byte>.Shared.Rent(4096);
        try
        {
            while (remaining > 0)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(0, Math.Min(remaining, buffer.Length)), token).ConfigureAwait(false);
                if (read == 0)
                    break;

                remaining -= read;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer, true);
        }
    }

    private static bool HasInvalidHeaderBytes(ReadOnlySpan<byte> bytes)
    {
        foreach (var value in bytes)
        {
            if (value > 126 || (value < 32 && value is not (9 or 10 or 13)))
                return true;
        }

        return false;
    }

    private static bool HasUnsupportedBody(ReadOnlySpan<char> name, ReadOnlySpan<char> value) => name.Equals("Transfer-Encoding", StringComparison.OrdinalIgnoreCase) ||
                                                                                                 (name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase) &&
                                                                                                  value is not "0");

    private static bool IsInvalidHeaderName(ReadOnlySpan<char> name)
    {
        foreach (var character in name)
        {
            if (!char.IsAsciiLetterOrDigit(character) && !"!#$%&'*+-.^_`|~".Contains(character, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    private static void LogRequest(IServerLogger logger, string path)
    {
        if (logger.IsEnabled(ServerLogLevel.Information))
            Events.LogRequestEvent.Write(logger, ServerLogLevel.Information, null, ValueTuple.Create(path));
    }

    private static bool MatchesMetricsPath(string configuredPath, string requestPath) => string.Equals(configuredPath, requestPath, StringComparison.OrdinalIgnoreCase) ||
                                                                                         (requestPath.Contains('%', StringComparison.Ordinal) && string.Equals(
                                                                                             configuredPath,
                                                                                             Uri.UnescapeDataString(requestPath),
                                                                                             StringComparison.OrdinalIgnoreCase));

    private static (Request? Request, Response? Error) ParseRequest(string headers)
    {
        var lines = headers.Split("\r\n");
        var start = lines[0].Split(' ');
        var badRequest = Response.Empty("400 Bad Request");
        if (start is not [_, ['/', ..], ("HTTP/1.1" or "HTTP/1.0")])
            return (null, badRequest);

        if (string.Equals(start[1], "/monitoring/pair", StringComparison.Ordinal))
        {
            if (!TryReadHeaders(lines, true, true, out _, out _) || !TryReadPairHeaders(lines, out var ticket))
                return (null, badRequest);
            if (!string.Equals(start[0], "POST", StringComparison.Ordinal) || !string.Equals(start[2], "HTTP/1.1", StringComparison.Ordinal))
                return (null, Response.Empty("405 Method Not Allowed"));
            return (new Request(start[1], null, null, false, ticket), null);
        }

        var head = string.Equals(start[0], "HEAD", StringComparison.Ordinal);
        var supportedMethod = head || string.Equals(start[0], "GET", StringComparison.Ordinal);
        if (!TryReadHeaders(lines, string.Equals(start[2], "HTTP/1.1", StringComparison.Ordinal), supportedMethod, out var bearer, out var apiKey))
            return (null, badRequest);

        if (NativeClusterCommand.IsCommand(start))
            return (new Request(start[1], bearer, null, false, null, CommandMethod: start[0]), null);

        if (!supportedMethod)
            return (null, Response.Empty("405 Method Not Allowed"));

        return Request.Read(lines, start[1], bearer, apiKey, head);
    }

    private static bool RejectTrailingBytes(ReadOnlySpan<byte> header, int total) =>
        total > header.Length + 4 && (header.StartsWith("POST /monitoring/pair "u8) || header.StartsWith("GET /cluster/"u8) || header.StartsWith("HEAD /cluster/"u8));

    private static bool TryReadHeaders(string[] lines, bool requireHost, bool rejectBody, out string? bearer, out string? apiKey)
    {
        bearer = null;
        apiKey = null;
        var authorizationSeen = false;
        var lengthSeen = false;
        var hostSeen = false;
        for (var i = 1; i < lines.Length; i++)
        {
            var line = lines[i].AsSpan();
            var colon = line.IndexOf(':');
            if (colon <= 0 || IsInvalidHeaderName(line[..colon]))
                return false;

            var name = line[..colon];
            var value = line[(colon + 1)..].Trim(" \t");
            if (!TryValidateHeader(name, value, rejectBody, ref hostSeen, ref lengthSeen))
                return false;

            if (!name.Equals("Authorization", StringComparison.OrdinalIgnoreCase))
                continue;
            if (authorizationSeen)
                return false;
            authorizationSeen = true;

            if (value.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
                bearer = value["Bearer ".Length..].Trim().ToString();
            else if (value.StartsWith("ApiKey ", StringComparison.OrdinalIgnoreCase))
                apiKey = value["ApiKey ".Length..].ToString();
        }

        return hostSeen || !requireHost;
    }

    private static bool TryReadPairHeaders(string[] lines, out string? ticket)
    {
        ticket = null;
        var lengthSeen = false;
        for (var i = 1; i < lines.Length; i++)
        {
            var colon = lines[i].IndexOf(':', StringComparison.Ordinal);
            var name = lines[i].AsSpan(0, colon);
            var value = lines[i].AsSpan(colon + 1).Trim();
            if (name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase))
            {
                if (lengthSeen)
                    return false;
                lengthSeen = true;
            }

            if (name.Equals("Authorization", StringComparison.OrdinalIgnoreCase))
            {
                if (!value.StartsWith("Pair ", StringComparison.Ordinal) || !PairingStore.IsSecret(value[5..].ToString()))
                    return false;
                ticket = value[5..].ToString();
            }
        }

        return lengthSeen && ticket != null;
    }

    private static bool TryValidateHeader(ReadOnlySpan<char> name, ReadOnlySpan<char> value, bool rejectBody, ref bool hostSeen, ref bool lengthSeen)
    {
        if (value.ContainsAny('\r', '\n'))
            return false;

        if (name.Equals("Content-Length", StringComparison.OrdinalIgnoreCase))
        {
            if (lengthSeen)
                return false;

            lengthSeen = true;
        }

        if (rejectBody && HasUnsupportedBody(name, value))
            return false;
        if (!name.Equals("Host", StringComparison.OrdinalIgnoreCase))
            return true;
        if (hostSeen || value.IsEmpty || value.IndexOfAny(InvalidHostCharacters) >= 0 || !Uri.TryCreate($"https://{value}", UriKind.Absolute, out var authority) ||
            authority.HostNameType == UriHostNameType.Unknown)
            return false;

        hostSeen = true;
        return true;
    }

    private static async Task WriteAsync(Stream stream, Response response, bool head, CancellationToken cancellationToken)
    {
        var type = response.ContentType == null ? string.Empty : $"Content-Type: {response.ContentType}\r\n";
        var cache = response.NoCache ? "Cache-Control: no-store, no-cache\r\nPragma: no-cache\r\nExpires: Thu, 01 Jan 1970 00:00:00 GMT\r\n" : string.Empty;
        var policy = response.Status switch
        {
            "401 Unauthorized" => "WWW-Authenticate: Bearer realm=\"management\"\r\n",
            "405 Method Not Allowed" => $"Allow: {response.Allow ?? "GET, HEAD"}\r\n",
            "202 Accepted" when response.Location != null => $"Location: {response.Location}\r\n",
            _ => string.Empty,
        };
        var header = string.Create(
            CultureInfo.InvariantCulture,
            $"HTTP/1.1 {response.Status}\r\n{type}{cache}{policy}Content-Length: {response.Body.Length}\r\nConnection: close\r\n\r\n");
        await stream.WriteAsync(Encoding.ASCII.GetBytes(header), cancellationToken).ConfigureAwait(false);
        if (!head && !response.Body.IsEmpty)
            await stream.WriteAsync(response.Body, cancellationToken).ConfigureAwait(false);
    }

    private async Task<(Request? Request, Response? Response)> ReadRequestAsync(Stream stream, CancellationToken cancellationToken)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(MaxHeaderBytes);
        try
        {
            var total = 0;
            var headerSize = 0;
            while (total < MaxHeaderBytes)
            {
                var read = await stream.ReadAsync(buffer.AsMemory(total, MaxHeaderBytes - total), cancellationToken).ConfigureAwait(false);
                if (read == 0)
                    return (null, null);
                var previous = total;
                total += read;
                var searchStart = Math.Max(0, previous - 3);
                var delimiter = buffer.AsSpan(searchStart, total - searchStart).IndexOf("\r\n\r\n"u8);
                headerSize = delimiter >= 0 ? searchStart + delimiter : total;
                if (headerSize > previous && HasInvalidHeaderBytes(buffer.AsSpan(previous, headerSize - previous)))
                    return (null, Response.Empty("400 Bad Request"));
                if (RejectTrailingBytes(buffer.AsSpan(0, headerSize), total))
                    return (null, Response.Empty("400 Bad Request"));
                if (delimiter >= 0)
                    break;
            }

            if (headerSize == total)
                return (null, Response.Empty("431 Request Header Fields Too Large"));

            var headers = Encoding.ASCII.GetString(buffer, 0, headerSize);
            var (request, error) = ParseRequest(headers);
            if (request is not { CommandMethod: { } method } write)
                return (request, error);
            if (_commands == null)
                return (null, Response.Empty("404 Not Found"));

            var body = buffer.AsMemory(headerSize + 4, total - headerSize - 4);
            var command = new NativeClusterCommand(method, write.Path, write.Bearer, headers, body);
            return (null, await _commands(command, stream, cancellationToken).ConfigureAwait(false));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer, true);
        }
    }

    private bool AuthenticatePairing(string credential)
    {
        try
        {
            return _pairing?.Authenticate(credential) == true;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidOperationException)
        {
            return false;
        }
    }

    private async ValueTask<Response> CheckReadinessAsync(CancellationToken cancellationToken)
    {
        var status = await _services.Require<ReadinessMonitor>().GetStatusAsync(cancellationToken).ConfigureAwait(false);
        return status switch
        {
            ReadinessStatus.Healthy => new Response(OkStatus, TextContentType, HealthyBody, true),
            ReadinessStatus.Degraded => new Response(OkStatus, TextContentType, DegradedBody, true),
            _ => new Response("503 Service Unavailable", TextContentType, UnhealthyBody, true),
        };
    }

    private async ValueTask<Response> ExecuteAsync(Request request, IPAddress remote, CancellationToken cancellationToken)
    {
        if (request.PairTicket != null)
            return RedeemPair(request.PairTicket);
        if (string.Equals(request.Path, "/monitoring/pair", StringComparison.Ordinal))
            return Response.Empty("405 Method Not Allowed");
        _ = Probes.TryGetValue(request.Path, out var probe);
        if (string.Equals(probe, "/health", StringComparison.Ordinal))
            return new Response(OkStatus, JsonContentType, CompatibilityHealthBody, false);

        if (string.Equals(probe, "/health/live", StringComparison.Ordinal))
            return new Response(OkStatus, TextContentType, HealthyBody, true);
        if (string.Equals(probe, "/health/ready", StringComparison.Ordinal))
            return await CheckReadinessAsync(cancellationToken).ConfigureAwait(false);

        if (string.Equals(probe, "/health/ready/details", StringComparison.Ordinal))
        {
            if (!await CanAccessDetailsAsync(remote, request.Bearer, cancellationToken, request.ApiKey).ConfigureAwait(false))
                return Response.Empty("401 Unauthorized");

            var provider = _services.Require<IHealthReadyDetailsProvider>();
            var snapshot = await provider.GetSnapshotAsync(cancellationToken).ConfigureAwait(false);
            var details = HealthDetailsResponseMapper.Build(snapshot);
            var body = JsonSerializer.SerializeToUtf8Bytes(details, RestJsonSerializerContext.Default.HealthReadyDetailsResponse);
            return new Response(OkStatus, JsonContentType, body, false);
        }

        var metrics = _services.Require<PrometheusMetricsEndpointOptions>();
        var response = Response.Empty("404 Not Found");
        if (metrics.Enabled && MatchesMetricsPath(metrics.Path, request.Path) && _services.Find<PrometheusMetricsScraper>() is { } scraper)
        {
            response = await CanAccessDetailsAsync(remote, request.Bearer, cancellationToken, request.ApiKey).ConfigureAwait(false)
                ? new Response(OkStatus, "text/plain; version=0.0.4", Encoding.UTF8.GetBytes(scraper.Scrape()), false)
                : Response.Empty("401 Unauthorized");
        }

        return response;
    }

    private Response RedeemPair(string ticket)
    {
        try
        {
            var credential = _pairing?.Redeem(ticket);
            return credential == null ? Response.Empty("401 Unauthorized") : new Response(OkStatus, TextContentType, Encoding.ASCII.GetBytes(credential), true);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or InvalidOperationException)
        {
            return Response.Empty("503 Service Unavailable");
        }
    }

    private ValueTask<Response> ReadClusterAsync(in Request request, CancellationToken token)
    {
        const string prefix = "/cluster/v1/";
        return _cluster != null && request.Path.StartsWith(prefix, StringComparison.Ordinal)
            ? _cluster(request.Path[prefix.Length..], request.Query, request.Bearer, token)
            : ValueTask.FromResult(Response.Empty("404 Not Found"));
    }

    internal readonly record struct Response(string Status, string? ContentType, ReadOnlyMemory<byte> Body, bool NoCache, string? Location = null, string? Allow = null)
    {
        internal int DrainBytes { get; init; }

        internal static Response Empty(string status) => new(status, null, ReadOnlyMemory<byte>.Empty, false);
    }

    private readonly record struct Request(string Path, string? Bearer, string? ApiKey, bool Head, string? PairTicket, string? Query = null, string? CommandMethod = null)
    {
        internal string? LastEventId { get; init; }

        internal static (Request? Request, Response? Error) Read(string[] lines, string target, string? bearer, string? apiKey, bool head)
        {
            var query = target.IndexOf('?', StringComparison.Ordinal);
            var path = query < 0 ? target : target[..query];
            var request = new Request(path, bearer, apiKey, head, null, query < 0 ? null : target[(query + 1)..]);
            if (!path.Equals("/cluster/v1/events", StringComparison.Ordinal))
                return (request, null);

            string? lastId = null;
            foreach (var header in lines.AsSpan(1))
            {
                if (!header.StartsWith("Last-Event-ID:", StringComparison.OrdinalIgnoreCase))
                    continue;
                if (lastId != null)
                    return (null, Response.Empty("400 Bad Request"));

                lastId = header["Last-Event-ID:".Length..].Trim();
            }

            return (request with { LastEventId = lastId }, null);
        }

        internal async Task ServeEventsAsync(Stream stream, NativeManagementEndpoint endpoint, CancellationTokenSource lifetime)
        {
            if (Head)
            {
                await WriteAsync(stream, Response.Empty("405 Method Not Allowed") with { Allow = "GET" }, true, lifetime.Token).ConfigureAwait(false);
                return;
            }

            lifetime.CancelAfter(Timeout.InfiniteTimeSpan);
            var error = await endpoint.StreamEvents!(stream, Query, LastEventId, Bearer, lifetime.Token).ConfigureAwait(false);
            if (error is { } response)
            {
                lifetime.CancelAfter(RequestTimeout);
                await WriteAsync(stream, response, false, lifetime.Token).ConfigureAwait(false);
            }
        }
    }

    private static class Events
    {
        internal static readonly LogEvent LogRequestEvent = new(3035, nameof(LogRequest), "Management request {Path}");
    }
}
