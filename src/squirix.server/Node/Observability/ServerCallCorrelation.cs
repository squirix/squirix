using System;
using System.Diagnostics;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;

namespace Squirix.Server.Node.Observability;

/// <summary>Correlates inbound RPC result logs with their trace activity.</summary>
[Immutable]
internal sealed class ServerCallCorrelation
{
    private readonly IServerLogger<ServerCallCorrelation> _log;
    private readonly string _nodeId;

    internal ServerCallCorrelation(IServerLogger<ServerCallCorrelation> log, string nodeId)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        _log = log;
        _nodeId = nodeId;
    }

    internal static Activity? StartActivity(string method, string? traceParent, string? traceState)
    {
        if (!ActivitySourceHolder.HasListeners)
            return null;

        ActivityContext parent = default;
        if (!string.IsNullOrEmpty(traceParent))
            _ = ActivityContext.TryParse(traceParent, traceState, out parent);

        return ActivitySourceHolder.StartServer(method, in parent);
    }

    internal object? CreateLogScope(string method, Activity? activity) =>
        _log.IsScopeEnabled ? Correlation.CreateScopeState(activity, _nodeId, method) : null;

    internal void LogResult(object? scope, FrameStatus status)
    {
        var level = status == FrameStatus.Ok ? ServerLogLevel.Trace : ServerLogLevel.Debug;
        if (scope == null || !_log.IsEnabled(level))
            return;

        _log.LogWithScope(level, new ServerLogEventId(3099, "ServerRpcResult"), status, null, static (result, _) => $"Server RPC completed with {result}.", scope);
    }
}
