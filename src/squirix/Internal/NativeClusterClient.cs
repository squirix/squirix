using System;
using System.Collections.Generic;
using System.Net.Security;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Observability;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Internal.Threading;
using Squirix.Transport;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Internal;

/// <summary>Discovers and routes native point calls directly to the serving data leader.</summary>
internal sealed class NativeClusterClient : IAsyncDisposable
{
    private readonly IClientPool _seeds;
    private readonly EndpointFailover _fallback;
    private readonly Func<CancellationToken, ValueTask<string>>? _tokenProvider;
    private readonly SslClientAuthenticationOptions? _tls;
    private readonly Channel<bool> _refresh = Channel.CreateBounded<bool>(1);
    private readonly Lock _lifetime = new();
    private readonly Dictionary<Uri, NodeClient> _clients = [];
    private NativeClusterTopology? _view;
    private NativeClusterTopology? _invalidated;
    private Task? _disposeTask;
    private int _disposed;

    internal NativeClusterClient(IClientPool seeds, EndpointFailover fallback, Func<CancellationToken, ValueTask<string>>? tokenProvider, SslClientAuthenticationOptions? tls)
    {
        _seeds = seeds;
        _fallback = fallback;
        _tokenProvider = tokenProvider;
        _tls = tls;
        _ = _refresh.Writer.TryWrite(true);
    }

    public ValueTask DisposeAsync() => new(AsyncLazyInitializer.EnsureStartedAsync(ref _disposeTask, this, static client => client.DisposeCoreAsync()));

    internal async ValueTask<TResult> ExecuteAsync<TState, TResult>(
        string key, Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action, TState state, CancellationToken token)
    {
        var slot = RedisHashSlot.GetSlot(key);
        var budget = DeadlineBudget.Start((_fallback.Clock.GetUtcNow() + CallPolicyDefaults.OperationDeadline).UtcDateTime, _fallback.Clock);
        try
        {
            return await ExecuteDirectAsync(slot, action, state, budget, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException failure)
        {
            RemoteRpcErrorMapper.Map(failure);
            throw;
        }
    }

    private static ValueTask<ClusterTopologyResponse> DiscoverAsync(NodeClient node, in DeadlineBudget budget, CancellationToken token) =>
        SendAsync(
            node,
            null,
            static (client, request, options) => client.CallAsync(BinaryOperation.ClusterTopology, request, ClusterTopologyResponse.Parser, in options),
            new ClusterTopologyRequest { Version = 1 },
            in budget,
            token);

    private static ValueTask<TResult> SendAsync<TState, TResult>(
        NodeClient node,
        ClusterDirectHint? direct,
        Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action,
        TState state,
        in DeadlineBudget budget,
        CancellationToken token) =>
        node.Policy.ExecuteTransportAsync(
            static (call, stopping, expires) => call.Action(call.Client, call.State, new BinaryCallOptions(call.Budget.ForwardDeadlineUtc, stopping, call.Token, expires, call.Direct)),
            (node.Client, State: state, Action: action, Budget: budget, Token: token, Direct: direct),
            budget,
            null,
            token);

    private static NativeClusterRoute ThrowNoRoute() => throw NoRoute();

    private static SquirixTransportException NoRoute() => new(new CallStatus(CacheTransportStatusCode.Unavailable, "No current native cluster route."));

    private async ValueTask<TResult> ExecuteDirectAsync<TState, TResult>(
        int slot, Func<BinaryCacheClient, TState, BinaryCallOptions, ValueTask<TResult>> action, TState state, DeadlineBudget budget, CancellationToken token)
    {
        var view = Volatile.Read(ref _view);
        if (view?.RouteFor(slot) == null || ReferenceEquals(view, Volatile.Read(ref _invalidated)))
            view = await RefreshAsync(view, budget, token).ConfigureAwait(false);

        var source = view.RouteFor(slot) ?? ThrowNoRoute();
        try
        {
            return await SendAsync(ClientFor(source.Address), source.Hint, action, state, in budget, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException ex) when (ex.Status.Redirect is { } redirect)
        {
            var destination = await FollowAsync(slot, source, view, redirect, budget, token).ConfigureAwait(false);
            return await SendAsync(ClientFor(destination.Address), destination.Hint, action, state, in budget, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException ex) when (ex.StatusCode == CacheTransportStatusCode.Unavailable)
        {
            Volatile.Write(ref _invalidated, view);
            throw;
        }
    }

    private async ValueTask<NativeClusterRoute> FollowAsync(
        int slot, NativeClusterRoute source, NativeClusterTopology view, ClusterNativeRedirect redirect, DeadlineBudget budget, CancellationToken token)
    {
        if (!view.AcceptsRedirect(slot, in source, redirect))
            view = await RefreshAsync(view, budget, token).ConfigureAwait(false);

        if (!view.AcceptsRedirect(slot, in source, redirect))
            throw NoRoute();

        var destination = new NativeClusterRoute(new Uri(redirect.Address), redirect.Hint);
        if (!destination.Hint.Asking)
            _ = Interlocked.CompareExchange(ref _view, view.WithLeader(in destination), view);

        return destination;
    }

    private async ValueTask<NativeClusterTopology> RefreshAsync(NativeClusterTopology? observed, DeadlineBudget budget, CancellationToken token)
    {
        var remaining = budget.Remaining;
        if (remaining <= TimeSpan.Zero)
            throw NoRoute();

        using var deadline = new TimedCancellation(remaining, _fallback.Clock, token);
        _ = await _refresh.Reader.ReadAsync(deadline.Token).ConfigureAwait(false);
        try
        {
            var current = Volatile.Read(ref _view);
            if (current != null && !ReferenceEquals(observed, current))
                return current;

            var next = await FetchAsync(current, budget, deadline.Token).ConfigureAwait(false);
            var accepted = current == null || next.CanReplace(current);
            return accepted && ReferenceEquals(Interlocked.CompareExchange(ref _view, next, current), current)
                ? next
                : Volatile.Read(ref _view)!;
        }
        finally
        {
            _ = _refresh.Writer.TryWrite(true);
        }
    }

    private async ValueTask<NativeClusterTopology> FetchAsync(NativeClusterTopology? current, DeadlineBudget budget, CancellationToken token)
    {
        if (current != null)
        {
            foreach (var address in current.Endpoints)
            {
                try
                {
                    var reply = await DiscoverAsync(ClientFor(address), in budget, token).ConfigureAwait(false);
                    var topology = NativeClusterTopology.Parse(reply);
                    if (topology.CanReplace(current))
                        return topology;
                }
                catch (SquirixTransportException error) when (error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
                {
                    // Another admitted endpoint may already have a usable committed map.
                }
            }
        }

        var boot = await _fallback.ExecuteAsync(
            static (node, execution, _, stopping) => DiscoverAsync(execution.Client._seeds.ForNode(node), in execution.Budget, stopping),
            (Client: this, Budget: budget),
            token).ConfigureAwait(false);
        return NativeClusterTopology.Parse(boot);
    }

    private NodeClient ClientFor(Uri address)
    {
        lock (_lifetime)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_clients.TryGetValue(address, out var existing))
                return existing;

#pragma warning disable CA2000 // The registry owns each policy and channel in the NodeClient value and drains both on disposal.
            var policy = new CallPolicy(_fallback.Clock, RpcAttemptTimeout.PerAttempt, 1, peer: address.Authority);
            var client = new NodeClient(new BinaryCacheClient(address, _tokenProvider, _tls), policy);
#pragma warning restore CA2000
            _clients.Add(address, client);
            return client;
        }
    }

    private async Task DisposeCoreAsync()
    {
        lock (_lifetime)
            _ = Interlocked.Exchange(ref _disposed, 1);

        foreach (var client in _clients.Values)
            client.Policy.BeginDrain();

        foreach (var client in _clients.Values)
        {
            await client.Policy.DisposeAsync().ConfigureAwait(false);
            await client.Client.DisposeAsync().ConfigureAwait(false);
        }
    }
}
