using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;
using Response = Squirix.Server.Networking.Management.NativeManagementEndpoint.Response;

namespace Squirix.Server.Node.Hosting;

/// <summary>Dispatches authorized reads on the same placement worker as the embedded facade.</summary>
internal sealed partial class ClusterHttpReads
{
    private static readonly LogEvent AuthorizationFailure = new(3048, nameof(AuthorizeAsync), "Cluster read authorization failed ({ExceptionType})");
    private static readonly LogEvent ReadOutcome = new(3049, nameof(ReadAsync), "Cluster read {Resource} returned {Status}");
    private readonly IServerLogger<ClusterHttpReads> _logger;
    private readonly ClusterReadAuthorizer _authorize;
    private readonly ClusterCapabilities _capabilities;
    private readonly CatalogHostState _catalog;
    private readonly ClusterPageTokens _tokens = new();
    private readonly RangePlacementWorker _worker;
    private int _active;

    private ClusterHttpReads(ClusterReadAuthorizer authorize, CatalogHostState catalog, RangePlacementWorker worker, IServerLogger<ClusterHttpReads> logger, bool readOnly, bool events)
    {
        _logger = logger;
        _capabilities = new ClusterCapabilities(true, readOnly, events, worker.SupportsLeadershipTransfer, worker.SupportsRebalance);
        _authorize = authorize;
        _catalog = catalog;
        _worker = worker;
    }

    internal static ClusterHttpReads? Create(IServiceProvider services, Uri origin, bool events = false)
    {
        if (services.Find<ClusterReadAuthorizer>() is not { } authorize)
            return events ? throw new InvalidOperationException("Cluster events require a cluster read authorizer.") : null;

        if (!string.Equals(origin.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
            throw new InvalidOperationException("Cluster reads require an HTTPS management listener.");

        foreach (var service in services.All<INodeService>())
        {
            if (service is RangePlacementWorker worker)
            {
                var logger = services.Require<IServerLoggerFactory>().CreateLogger<ClusterHttpReads>();
                return new ClusterHttpReads(authorize, services.Require<CatalogHostState>(), worker, logger, services.Find<ClusterCommandAuthorizer>() == null, events);
            }
        }

        throw new InvalidOperationException("Cluster reads require a dynamic cluster.");
    }

    internal async ValueTask<Response> ReadAsync(string path, string? query, string? bearer, CancellationToken token)
    {
        var response = await HandleAsync(path, query, bearer, token).ConfigureAwait(false);
        if (_logger.IsEnabled(ServerLogLevel.Information))
        {
            var resource = ClusterHttpQuery.IsKnown(path) ? ClusterHttpQuery.ResourceName(path) : "unknown";
            ReadOutcome.Write(_logger, ServerLogLevel.Information, null, (resource, response.Status));
        }

        return response;
    }

    private async ValueTask<Response> HandleAsync(string path, string? query, string? bearer, CancellationToken token)
    {
        if (!ClusterHttpQuery.IsKnown(path))
            return Response.Empty("404 Not Found");

        if (string.IsNullOrEmpty(bearer) || bearer.AsSpan().ContainsAny(' ', '\t'))
            return ClusterHttpResponse.Error("401 Unauthorized", "authenticationRequired");

        var active = Interlocked.Increment(ref _active);
        try
        {
            if (active > 8)
                return ClusterHttpResponse.Error("429 Too Many Requests", "overloaded");

            var access = await AuthorizeAsync(bearer, token).ConfigureAwait(false);
            if (access == ClusterReadAccess.Unauthenticated)
                return ClusterHttpResponse.Error("401 Unauthorized", "authenticationRequired");

            if (access is not (ClusterReadAccess.Read or ClusterReadAccess.ReadWithAddresses))
                return ClusterHttpResponse.Error("403 Forbidden", "forbidden");

            var request = ClusterHttpQuery.Parse(path, query, _tokens);
            return request != null
                ? await DispatchAsync(request, access, token).ConfigureAwait(false)
                : ClusterHttpResponse.Error("400 Bad Request", "invalidRequest");
        }
        finally
        {
            _ = Interlocked.Decrement(ref _active);
        }
    }

    private async ValueTask<ClusterReadAccess> AuthorizeAsync(string bearer, CancellationToken token)
    {
        try
        {
            var access = await _authorize(_catalog.Manifest.ClusterId, bearer, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            return access;
        }
        catch (Exception error)
        {
            token.ThrowIfCancellationRequested();
            if (_logger.IsEnabled(ServerLogLevel.Warning))
                AuthorizationFailure.Write(_logger, ServerLogLevel.Warning, null, ValueTuple.Create(error.GetType().Name));

            return ClusterReadAccess.Forbidden;
        }
    }

    private async Task<Response> DispatchAsync(ClusterHttpQuery request, ClusterReadAccess access, CancellationToken token)
    {
        var query = request.Query;
        var page = request.Collection is ClusterCollection.Topology or ClusterCollection.Snapshot ? null : query;
        try
        {
            var view = await _worker.ReadViewAsync(request.Collection, query.ExpectedClusterId, query.RequireCatalogQuorum, page, token).ConfigureAwait(false);
            return ClusterHttpResponse.Create(_catalog, request, view, access, _tokens, _capabilities, token);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted)
        {
            token.ThrowIfCancellationRequested();
            return ClusterHttpResponse.Error("503 Service Unavailable", "quorumUnavailable");
        }
    }
}
