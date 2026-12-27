using System;
using System.Buffers;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Management;
using Squirix.Server.Node.Services;
using Response = Squirix.Server.Networking.Management.NativeManagementEndpoint.Response;

namespace Squirix.Server.Node.Hosting;

internal sealed class ClusterHttpCommands
{
    private static readonly LogEvent AuthorizationFailure = new(3051, nameof(AuthorizeAsync), "Command authorization failed ({ExceptionType})");
    private static readonly LogEvent Audit = new(
        3050,
        "ClusterCommand",
        "Cluster {ClusterId} command {Command} actor {ActorId} target {TargetId} correlation {CorrelationId} operation {OperationRef} decision {Decision} outcome {Outcome} code {Code}");

    private readonly ClusterCommandAuthorizer _authorize;
    private readonly CatalogHostState _catalog;
    private readonly IServerLogger<ClusterHttpCommands> _logger;
    private readonly RangePlacementWorker _worker;
    private int _active;

    private ClusterHttpCommands(ClusterCommandAuthorizer authorize, CatalogHostState catalog, RangePlacementWorker worker, IServerLogger<ClusterHttpCommands> logger)
    {
        _authorize = authorize;
        _catalog = catalog;
        _worker = worker;
        _logger = logger;
    }

    internal static Func<NativeClusterCommand, Stream, CancellationToken, ValueTask<Response>>? Create(IServiceProvider services, Uri origin)
    {
        if (services.Find<ClusterCommandAuthorizer>() is not { } authorize)
            return null;
        if (!string.Equals(origin.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal))
            throw new InvalidOperationException("Cluster commands require an HTTPS management listener.");

        foreach (var service in services.All<INodeService>())
        {
            if (service is RangePlacementWorker worker)
            {
                var logger = services.Require<IServerLoggerFactory>().CreateLogger<ClusterHttpCommands>();
                return new ClusterHttpCommands(authorize, services.Require<CatalogHostState>(), worker, logger).HandleAsync;
            }
        }

        throw new InvalidOperationException("Cluster commands require a dynamic cluster.");
    }

    private static Response Unsupported(string path, Guid correlation)
    {
        if (path.Equals("/cluster/v1/leadership-transfers", StringComparison.Ordinal) || path.Equals("/cluster/v1/placement/evaluations", StringComparison.Ordinal))
            return ClusterCommandResponse.Error(409, correlation);

        const string prefix = "/cluster/v1/";
        return path.StartsWith(prefix, StringComparison.Ordinal) && ClusterHttpQuery.IsKnown(path[prefix.Length..])
            ? ClusterCommandResponse.Error(405, correlation)
            : Response.Empty("404 Not Found");
    }

    private async ValueTask<Response> HandleAsync(NativeClusterCommand request, Stream stream, CancellationToken token)
    {
        var query = request.Path.IndexOf('?', StringComparison.Ordinal);
        var path = query < 0 ? request.Path : request.Path[..query];
        var (kind, method) = ClusterCommandBody.Route(path);
        var correlation = Guid.NewGuid();
        if (kind == ClusterCommandKind.None)
            return Unsupported(path, correlation);
        if (!string.Equals(method, request.Method, StringComparison.Ordinal))
            return ClusterCommandResponse.Error(405, correlation) with { Allow = method };

        var audit = new Attempt();
        var active = Interlocked.Increment(ref _active);
        try
        {
            return active > 4
                ? audit.Reject(429, correlation)
                : await ExecuteAsync(request, stream, kind, correlation, audit, token).ConfigureAwait(false);
        }
        finally
        {
            _ = Interlocked.Decrement(ref _active);
            if (_logger.IsEnabled(ServerLogLevel.Information))
            {
                Audit.Write(
                    _logger,
                    ServerLogLevel.Information,
                    null,
                    (_catalog.Manifest.ClusterId, kind, audit.Actor, audit.Target, correlation, audit.Operation, audit.Decision, audit.Outcome, audit.Code));
            }
        }
    }

    private async Task<Response> ExecuteAsync(
        NativeClusterCommand request,
        Stream stream,
        ClusterCommandKind kind,
        Guid correlation,
        Attempt audit,
        CancellationToken token)
    {
        if (string.IsNullOrEmpty(request.Bearer) || request.Bearer.AsSpan().ContainsAny(' ', '\t'))
            return audit.Reject(401, correlation);

        var error = request.Validate(out var length);
        if (error == 413)
            return audit.Reject(error, correlation) with { DrainBytes = Math.Min(length - request.Prefix.Length, 2 * NativeClusterCommand.MaximumBytes) };
        if (error != 0)
            return audit.Reject(error, correlation);

        ICatalogEdit edit;
        var body = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            await request.ReadBodyAsync(stream, body.AsMemory(0, length), token).ConfigureAwait(false);
            var grant = await AuthorizeAsync(kind, request.Bearer, token).ConfigureAwait(false);
            if (grant?.ActorId is not { } actor)
                return audit.Reject(ReferenceEquals(grant, ClusterCommandGrant.Unauthenticated) ? 401 : 403, correlation);

            audit.Actor = actor;
            audit.Decision = "authorized";
            edit = ClusterCommandBody.Parse(kind, body.AsSpan(0, length), _catalog.Manifest);
        }
        catch (Exception exception) when (exception is JsonException or EndOfStreamException)
        {
            return audit.Reject(400, correlation);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(body, true);
        }

        audit.Target = ClusterCommandBody.Target(edit);
        token.ThrowIfCancellationRequested();
        audit.Outcome = ClusterCommandOutcome.Unknown;
        var result = await _worker.SubmitAsync(edit, token).ConfigureAwait(false);
        audit.Outcome = result.Outcome;
        audit.Operation = result.Operation?.OperationRef;
        audit.Code = Enum.GetName(result.Code);
        return ClusterCommandResponse.Create(result, correlation);
    }

    private async ValueTask<ClusterCommandGrant?> AuthorizeAsync(ClusterCommandKind kind, string bearer, CancellationToken token)
    {
        try
        {
            var grant = await _authorize(_catalog.Manifest.ClusterId, kind, bearer, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            return grant;
        }
        catch (Exception error)
        {
            token.ThrowIfCancellationRequested();
            if (_logger.IsEnabled(ServerLogLevel.Warning))
                AuthorizationFailure.Write(_logger, ServerLogLevel.Warning, null, ValueTuple.Create(error.GetType().Name));

            return ClusterCommandGrant.Forbidden;
        }
    }

    private sealed class Attempt
    {
        internal Guid? Actor { get; set; }

        internal Guid? Target { get; set; }

        internal string? Operation { get; set; }

        internal string Decision { get; set; } = "denied";

        internal ClusterCommandOutcome Outcome { get; set; } = ClusterCommandOutcome.Rejected;

        internal string? Code { get; set; }

        internal Response Reject(int status, Guid correlation)
        {
            var error = ClusterCommandResponse.Error(status, correlation);
            Code = error.Status;
            return error;
        }
    }
}
