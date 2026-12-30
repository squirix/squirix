using System;
using System.Security.Claims;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Adapters.Requests;

/// <summary>Metadata carried from the listener into authorization and cache dispatch.</summary>
internal sealed class CacheRequestContext : ICacheRequestContext
{
    private const int RouteReady = 2;
    private const int RouteWriting = 1;
    private object? _admissionGate;
    private byte[]? _distributedBody;
    private int _routeState;
    private string? _routedCacheName;
    private string? _routedGroupId;
    private string? _routedKey;
    private ServerKeyValidationError? _routedKeyError;

    public string? AdmissionClientId { get; internal set; }

    public ClusterDirectHint? ClusterDirectHint => DirectCall?.Hint;

    public bool Forwarded { get; internal set; }

    public bool IsResp { get; internal init; }

    public object? LogScope { get; internal set; }

    public bool ReportUnknownMutationOutcome { get; internal set; }

    public (int Lane, Task Predecessor)? SessionOrder => Write?.SessionOrder;

    public string? RequiredLocalGroup { get; internal set; }

    internal string? ClientId { get; set; }

    internal IClientConnection? Connection { get; init; }

    internal string? ConnectionId { get; init; }

    internal ServerDeadlineBudget? Deadline { get; set; }

    internal ClusterDirectCall? DirectCall { get; set; }

    internal required string Path { get; set; }

    internal CancellationToken RequestAborted { get; init; }

    internal IServiceProvider? RequestServices { get; init; }

    internal SessionWrite? Write { get; set; }

    internal string? TraceParent { get; set; }

    internal string? TraceState { get; set; }

    internal ClaimsPrincipal? User { get; set; }

    public string? FindGroup(string cacheName, string key) =>
        Volatile.Read(ref _routeState) == RouteReady && ReferenceEquals(_routedKey, key) && string.Equals(_routedCacheName, cacheName, StringComparison.Ordinal)
            ? _routedGroupId
            : null;

    public void EnteredMutationQueue(CacheKey key) => Write?.HandOff(key);

    public void JournalReady(CacheKey key, int lane)
    {
        if (Write is { } write && write.PlainSet == key)
            write.Submitted.JournalReady(key, lane);
    }

    public bool IsAdmitted(object gate) => ReferenceEquals(Volatile.Read(ref _admissionGate), gate);

    public void RecordRoute(string cacheName, string key, ServerKeyValidationError? error, string? groupId)
    {
        if (Interlocked.CompareExchange(ref _routeState, RouteWriting, 0) != 0)
            return;

        _routedCacheName = cacheName;
        _routedKey = key;
        _routedKeyError = error;
        _routedGroupId = groupId;
        Volatile.Write(ref _routeState, RouteReady);
    }

    public bool TryGet(string? key, out ServerKeyValidationError? error)
    {
        if (Volatile.Read(ref _routeState) == RouteReady && ReferenceEquals(_routedKey, key))
        {
            error = _routedKeyError;
            return true;
        }

        error = null;
        return false;
    }

    internal void SetAdmissionGate(object? gate) => Volatile.Write(ref _admissionGate, gate);

    internal void SetDistributedBody(byte[] owned) => _distributedBody = owned;

    /// <summary>Transfers ownership once, even if a reroute invokes the local handler again.</summary>
    /// <returns>The dedicated body or null when the handler must copy the payload.</returns>
    internal byte[]? TakeDistributedBody() => Interlocked.Exchange(ref _distributedBody, null);
}
