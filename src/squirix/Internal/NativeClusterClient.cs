using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net.Security;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Observability;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Internal.Threading;
using Squirix.Networking.Scurry;
using Squirix.Transport;
using Squirix.Transport.Wire;

namespace Squirix.Internal;

/// <summary>Discovers and routes native point calls directly to the serving data leader.</summary>
internal sealed partial class NativeClusterClient : IAsyncDisposable
{
    private readonly Dictionary<Uri, NodeClient> _clients = [];
    private readonly EndpointFailover _fallback;
    private readonly Lock _lifetime = new();
    private readonly Channel<bool> _refresh = Channel.CreateBounded<bool>(1);
    private readonly IClientPool _seeds;
    private readonly SslClientAuthenticationOptions? _tls;
    private readonly Func<CancellationToken, ValueTask<string>>? _tokenProvider;
    private Task? _disposeTask;
    private int _disposed;
    private NativeClusterTopology? _invalidated;
    private Task _retiring = Task.CompletedTask;
    private NativeClusterTopology? _view;

    internal NativeClusterClient(IClientPool seeds, EndpointFailover fallback, Func<CancellationToken, ValueTask<string>>? tokenProvider, SslClientAuthenticationOptions? tls)
    {
        _seeds = seeds;
        _fallback = fallback;
        _tokenProvider = tokenProvider;
        _tls = tls;
        _ = _refresh.Writer.TryWrite(true);
    }

    internal Func<Uri, BinaryCacheClient>? EndpointFactory { get; init; }

    public ValueTask DisposeAsync() => new(AsyncLazyInitializer.EnsureStartedAsync(ref _disposeTask, this, static client => client.DisposeCoreAsync()));

    internal async ValueTask<TResult> ExecuteAsync<TState, TResult>(
        string key,
        Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
        TState state,
        CancellationToken token,
        bool readOnly = false,
        IReadOnlyList<string>? atomicKeys = null)
    {
        var budget = DeadlineBudget.Start((_fallback.Clock.GetUtcNow() + CallPolicyDefaults.OperationDeadline).UtcDateTime, _fallback.Clock);
        try
        {
            return await ExecuteDirectAsync(key, action, state, budget, readOnly, atomicKeys, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException failure)
        {
            RemoteRpcErrorMapper.Map(failure);
            throw;
        }
    }

    internal async ValueTask<NativeClusterTopology?> GetBatchTopologyAsync(CancellationToken token)
    {
        var view = Volatile.Read(ref _view);
        if (view != null && !ReferenceEquals(view, Volatile.Read(ref _invalidated)))
            return view;

        var budget = DeadlineBudget.Start((_fallback.Clock.GetUtcNow() + CallPolicyDefaults.OperationDeadline).UtcDateTime, _fallback.Clock);
        try
        {
            return await RefreshAsync(view, budget, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException)
        {
            // Discovery only groups work. Each point call still reports its own outcome.
            return Volatile.Read(ref _view);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            return Volatile.Read(ref _view);
        }
    }

    private static ValueTask<ClusterTopologyResponse> DiscoverAsync(NodeClient node, in DeadlineBudget budget, CancellationToken token) => SendAsync(
        node,
        null,
        static (client, request, options) => client.CallAsync(BinaryOperation.ClusterTopology, request, ClusterTopologyResponse.Parser, in options),
        new ClusterTopologyRequest { Version = 2 },
        in budget,
        token);

    private static async Task DisposeClientAsync(NodeClient client)
    {
        await client.Policy.DisposeAsync().ConfigureAwait(false);
        await client.Client.DisposeAsync().ConfigureAwait(false);
    }

    private static SquirixTransportException NoRoute(string detail = "No current native cluster route.") => new(new CallStatus(CacheTransportStatusCode.Unavailable, detail));

    private static ValueTask<TResult> SendAsync<TState, TResult>(
        NodeClient node,
        ClusterDirectHint? direct,
        Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
        TState state,
        in DeadlineBudget budget,
        CancellationToken token) => node.Policy.ExecuteTransportAsync(
        static (call, stopping, expires) => call.Action(call.Client, call.State, new BinaryCallOptions(call.Budget.ForwardDeadlineUtc, stopping, call.Token, expires, call.Direct)),
        (node.Client, State: state, Action: action, Budget: budget, Token: token, Direct: direct),
        budget,
        null,
        token);

    private static NativeClusterRoute ThrowNoRoute() => throw NoRoute(ClusterNativeRedirect.RouteUnavailable);

    private NodeClient ClientFor(Uri address)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Volatile.Read(ref _view)?.ContainsEndpoint(address) != true)
            throw NoRoute(ClusterNativeRedirect.RouteUnavailable);
        if (_clients.TryGetValue(address, out var existing))
            return existing;

#pragma warning disable CA2000 // The registry owns each policy and channel in the NodeClient value and drains both on disposal.
        var policy = new CallPolicy(_fallback.Clock, RpcAttemptTimeout.PerAttempt, 1, peer: address.Authority);
        var client = new NodeClient(EndpointFactory?.Invoke(address) ?? new BinaryCacheClient(address, _tokenProvider, _tls, identity: (_seeds as ClientPool)?.Identity), policy);
#pragma warning restore CA2000
        _clients.Add(address, client);
        return client;
    }

    private ValueTask<ClusterTopologyResponse> DiscoverAtEndpointAsync(Uri address, in DeadlineBudget budget, CancellationToken token)
    {
        lock (_lifetime)
            return DiscoverAsync(ClientFor(address), in budget, token);
    }

    private async ValueTask<NativeClusterTopology?> DiscoverKnownAsync(
        NativeClusterTopology current,
        DeadlineBudget budget,
        string? failedKey,
        ulong minimumRevision,
        string? failedGroup,
        CancellationToken token)
    {
        var refused = failedKey is { } key ? current.RouteFor(key) : null;
        NativeClusterTopology? retained = null;
        foreach (var address in current.Endpoints)
        {
            try
            {
                var reply = await DiscoverAtEndpointAsync(address, in budget, token).ConfigureAwait(false);
                var topology = NativeClusterTopology.Parse(reply).RetainTermBounds(current);
                if (!topology.CanReplace(current))
                    continue;

                if (topology.Revision >= minimumRevision && Routing.HasReplacementLeader(topology, current, failedGroup) &&
                    (failedKey is not { } rejected || (topology.RouteFor(rejected) is { } found && found != refused)))
                    return topology;

                // A reachable peer can still advertise the refused leader after becoming isolated.
                if (retained == null || topology.CanReplace(retained))
                    retained = topology;
            }
            catch (SquirixTransportException error) when (error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
            {
                // Another admitted endpoint may already have a usable committed map.
            }
        }

        return retained;
    }

    private async Task DisposeCoreAsync()
    {
        Task retirement;
        lock (_lifetime)
        {
            _ = Interlocked.Exchange(ref _disposed, 1);
            retirement = _retiring;
        }

        foreach (var client in _clients.Values)
            client.Policy.BeginDrain();

        foreach (var client in _clients.Values)
            await DisposeClientAsync(client).ConfigureAwait(false);

        await retirement.ConfigureAwait(false);
    }

    private async ValueTask<TResult> ExecuteDirectAsync<TState, TResult>(
        string key,
        Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
        TState state,
        DeadlineBudget budget,
        bool readOnly,
        IReadOnlyList<string>? atomicKeys,
        CancellationToken token)
    {
        var cached = Volatile.Read(ref _view);
        var view = await GetViewAsync(key, in budget, token).ConfigureAwait(false);
        const int maxRoutingAttempts = 5;
        var sends = 0;
        var routingAttempt = 1;
        var backoffAttempt = 1;
        NativeClusterTopology? retriedReadView = null;
        long? firstRouteWait = null;
        while (true)
        {
            try
            {
                if (Routing.NeedsRefresh(atomicKeys, view, cached))
                {
                    // A cached split or overlay may have ended. Re-evaluate the whole set before any data call.
                    cached = null;
                    view = await RefreshAsync(view, budget, token, minimumRevision: view.Revision + 1).ConfigureAwait(false);
                }

                var source = Routing.RequireRoute(view, key, atomicKeys);
                try
                {
                    return await PointAttempt.DispatchAsync(this, in source, action, state, in budget, (++sends, false), token).ConfigureAwait(false);
                }
                catch (SquirixTransportException ex) when (Routing.DirectRedirect(atomicKeys, ex) is { } redirect)
                {
                    var destination = await FollowAsync(key, source, view, redirect, budget, token).ConfigureAwait(false);
                    return await PointAttempt.DispatchAsync(this, in destination, action, state, in budget, (++sends, true), token).ConfigureAwait(false);
                }
            }
            catch (SquirixTransportException ex) when (ex.Status.IsUnavailableOrRedirect)
            {
                // Retry a mutation only before submission or on definite refusal, including after ASK. Reads always recheck authority.
                var delay = CallPolicyDefaults.RetryDelay(backoffAttempt++);
                if (!CanRetry(ex, delay) || budget.Remaining <= delay)
                    throw;

                await Task.Delay(delay, budget.Clock, token).ConfigureAwait(false);
                view = await GetViewAsync(key, in budget, token).ConfigureAwait(false);
            }
        }

        bool CanRetry(SquirixTransportException error, TimeSpan delay)
        {
            if (Routing.AwaitsAuthority(error, readOnly))
            {
                Volatile.Write(ref _invalidated, view);
                firstRouteWait ??= budget.Clock.GetTimestamp();
                return budget.Clock.GetElapsedTime(firstRouteWait.Value) + delay < RpcAttemptTimeout.PerAttempt;
            }

            if (Routing.KeepRoute(error, readOnly, view, ref retriedReadView))
                return routingAttempt++ < maxRoutingAttempts;

            Volatile.Write(ref _invalidated, view);
            return Routing.AllowsRetry(routingAttempt++, maxRoutingAttempts, readOnly, error);
        }
    }

    private async ValueTask<NativeClusterTopology> FetchAsync(
        NativeClusterTopology? current,
        DeadlineBudget budget,
        string? failedKey,
        ulong minimumRevision,
        string? failedGroup,
        CancellationToken token)
    {
        if (current != null && await DiscoverKnownAsync(current, budget, failedKey, minimumRevision, failedGroup, token).ConfigureAwait(false) is { } known)
            return known;

        var boot = await _fallback.ExecuteAsync(
            static (node, execution, _, stopping) => DiscoverAsync(execution.Client._seeds.ForNode(node), in execution.Budget, stopping),
            (Client: this, Budget: budget),
            token).ConfigureAwait(false);
        var topology = NativeClusterTopology.Parse(boot);
        (_seeds as ClientPool)?.Identity.Validate(topology.Cluster, false);
        return topology.RetainTermBounds(current);
    }

    private async ValueTask<NativeClusterRoute> FollowAsync(
        string key,
        NativeClusterRoute source,
        NativeClusterTopology view,
        ClusterNativeRedirect redirect,
        DeadlineBudget budget,
        CancellationToken token)
    {
        if (!view.AcceptsRedirect(key, in source, redirect))
            view = await RefreshAsync(view, budget, token, key).ConfigureAwait(false);

        if (!view.AcceptsRedirect(key, in source, redirect))
            throw NoRoute(ClusterNativeRedirect.RouteUnavailable);

        var destination = new NativeClusterRoute(new Uri(redirect.Address), redirect.Hint);
        _ = Interlocked.CompareExchange(ref _view, view.WithLeader(in destination), view);

        return destination;
    }

    private ValueTask<NativeClusterTopology> GetViewAsync(string key, in DeadlineBudget budget, CancellationToken token)
    {
        var view = Volatile.Read(ref _view);
        return view?.RouteFor(key) == null || ReferenceEquals(view, Volatile.Read(ref _invalidated)) ? RefreshAsync(view, budget, token, key) : ValueTask.FromResult(view);
    }

    private async ValueTask<NativeClusterTopology> PublishAsync(NativeClusterTopology next, NativeClusterTopology? expected)
    {
        next = next.RetainTermBounds(expected);
        Task retirement;
        lock (_lifetime)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            var observed = Interlocked.CompareExchange(ref _view, next, expected);
            if (!ReferenceEquals(observed, expected))
                return observed!;

            retirement = _retiring = RetireAbsentClientsAsync(next);
        }

        await retirement.ConfigureAwait(false);

        return next;
    }

    private async ValueTask<NativeClusterTopology> RefreshAsync(
        NativeClusterTopology? observed,
        DeadlineBudget budget,
        CancellationToken token,
        string? failedKey = null,
        ulong minimumRevision = 0,
        string? failedGroup = null)
    {
        var remaining = budget.Remaining;
        if (remaining <= TimeSpan.Zero)
            throw NoRoute();

        using var deadline = new TimedCancellation(remaining, _fallback.Clock, token);
        var acquired = false;
        try
        {
            _ = await _refresh.Reader.ReadAsync(deadline.Token).ConfigureAwait(false);
            acquired = true;
            var current = Volatile.Read(ref _view);
            if (current != null && !ReferenceEquals(observed, current) && current.Revision >= minimumRevision &&
                (failedGroup == null || current.LeaderFor(failedGroup) != observed?.LeaderFor(failedGroup)))
                return current;

            var next = await FetchAsync(current, budget, failedKey, minimumRevision, failedGroup, deadline.Token).ConfigureAwait(false);
            return current == null || next.CanReplace(current) ? await PublishAsync(next, current).ConfigureAwait(false) : Volatile.Read(ref _view)!;
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
        {
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DeadlineExceeded, "Request deadline exceeded."));
        }
        finally
        {
            if (acquired)
                _ = _refresh.Writer.TryWrite(true);
        }
    }

    private Task RetireAbsentClientsAsync(NativeClusterTopology next)
    {
        List<Uri>? absent = null;
        foreach (var address in _clients.Keys)
        {
            if (!next.ContainsEndpoint(address))
                (absent ??= []).Add(address);
        }

        if (absent == null)
            return Task.CompletedTask;

        var retiring = new Task[absent.Count];
        for (var i = 0; i < absent.Count; i++)
        {
            var address = absent[i];
            var client = _clients[address];
            client.Policy.BeginDrain();
            _ = _clients.Remove(address);
            retiring[i] = DisposeClientAsync(client);
        }

        return Task.WhenAll(retiring);
    }

    private ValueTask<TResult> SendToEndpointAsync<TState, TResult>(
        in NativeClusterRoute route,
        Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
        TState state,
        in DeadlineBudget budget,
        CancellationToken token)
    {
        lock (_lifetime)
            return SendAsync(ClientFor(route.Address), route.Hint, action, state, in budget, token);
    }

    private static class PointAttempt
    {
        internal static ValueTask<TResult> DispatchAsync<TState, TResult>(
            NativeClusterClient client,
            in NativeClusterRoute route,
            Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
            TState state,
            in DeadlineBudget budget,
            (int Number, bool Redirected) attempt,
            CancellationToken token) =>
            NativeAttemptDiagnostics.Observe(attempt.Number, attempt.Redirected)
                ? TraceAsync(client, route, action, state, budget, attempt, token)
                : client.SendToEndpointAsync(in route, action, state, in budget, token);

        private static async ValueTask<TResult> TraceAsync<TState, TResult>(
            NativeClusterClient client,
            NativeClusterRoute route,
            Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
            TState state,
            DeadlineBudget budget,
            (int Number, bool Redirected) attempt,
            CancellationToken token)
        {
            using var activity = NativeAttemptDiagnostics.Start(route.Hint, route.Address.Authority, attempt.Number, attempt.Redirected);
            try
            {
                var result = await client.SendToEndpointAsync(in route, action, state, in budget, token).ConfigureAwait(false);
                _ = activity?.SetStatus(ActivityStatusCode.Ok);
                return result;
            }
            catch (SquirixTransportException error)
            {
                NativeAttemptDiagnostics.RecordFailure(activity, error);
                throw;
            }
        }
    }

    private static class Routing
    {
        internal static bool AllowsRetry(int attempt, int limit, bool readOnly, SquirixTransportException error) =>
            attempt < limit && (readOnly || error.FailedBeforeSubmission || error.Status.IsRouteRefusal);

        internal static bool AwaitsAuthority(SquirixTransportException error, bool readOnly) =>
            string.Equals(error.Status.Detail, ClusterNativeRedirect.Retry, StringComparison.Ordinal) ||
            (readOnly && error.StatusCode == CacheTransportStatusCode.Unavailable &&
             (error.FailedBeforeSubmission || string.Equals(error.Status.Detail, ClusterNativeRedirect.RouteUnavailable, StringComparison.Ordinal)));

        internal static ClusterNativeRedirect? DirectRedirect(IReadOnlyList<string>? atomicKeys, SquirixTransportException error) =>
            atomicKeys == null ? error.Status.Redirect : null;

        internal static bool HasReplacementLeader(NativeClusterTopology topology, NativeClusterTopology current, string? failedGroup) => failedGroup == null ||
            topology.Revision > current.Revision || (topology.LeaderFor(failedGroup) is { } leader && leader != current.LeaderFor(failedGroup));

        internal static bool KeepRoute(SquirixTransportException error, bool readOnly, NativeClusterTopology view, ref NativeClusterTopology? retried)
        {
            // A clock refusal needs fresh voter samples, not a new topology.
            if (error.Status.IsClockRefusal)
                return true;

            // A concurrent apply can invalidate a read fence without changing the leader. Request a fresh
            // quorum read once per view before making unrelated point calls wait for cluster discovery.
            if (!readOnly || ReferenceEquals(retried, view) || error.StatusCode != CacheTransportStatusCode.Unavailable ||
                (!string.Equals(error.Status.Detail, ClusterNativeRedirect.ReadQuorumUnconfirmed, StringComparison.Ordinal) && !string.Equals(
                    error.Status.Detail,
                    ClusterNativeRedirect.ReadIndexUnapplied,
                    StringComparison.Ordinal)))
                return false;

            retried = view;
            return true;
        }

        internal static bool NeedsRefresh(IReadOnlyList<string>? atomicKeys, NativeClusterTopology view, NativeClusterTopology? cached) =>
            atomicKeys != null && ReferenceEquals(view, cached) && !view.CanRemoveAtomically(atomicKeys);

        internal static NativeClusterRoute RequireRoute(NativeClusterTopology view, string key, IReadOnlyList<string>? atomicKeys) =>
            atomicKeys != null && !view.CanRemoveAtomically(atomicKeys)
                ? throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, AtomicSlotContract.CrossSlotDetail))
                : view.RouteFor(key) ?? ThrowNoRoute();
    }
}
