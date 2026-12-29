using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Errors;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Adapters.Wire;

/// <summary>Sends an inbound single-key RPC unchanged from the entry node to the key owner and returns the owner response as is.</summary>
/// <remarks>
/// The entry node takes its own backpressure admission for the duration of the hop, including any slowdown delay and queue wait, but reserves
/// no replay outcome, runs no cache pipeline and writes no journal record: only the owner does. The owner admits the forwarded call only to a
/// free slot and refuses it at once otherwise, so a forwarded request waits in at most one admission queue and nodes never wait on each
/// other. The request instance is sent as parsed.
/// </remarks>
[Immutable]
internal sealed class OwnerRpcForwarder
{
    private readonly IBackpressureClientIdResolver _clientIdResolver;
    private readonly IBackpressureGate _gate;
    private readonly bool _mutationReplay;
    private readonly IServerClientPool _pool;
    private readonly RingAgreement _ringAgreement;

    internal OwnerRpcForwarder(
        IServerClientPool pool,
        IBackpressureGate gate,
        IBackpressureClientIdResolver clientIdResolver,
        RingAgreement ringAgreement,
        bool mutationReplay = false)
    {
        ArgumentNullException.ThrowIfNull(pool);
        ArgumentNullException.ThrowIfNull(gate);
        ArgumentNullException.ThrowIfNull(clientIdResolver);
        ArgumentNullException.ThrowIfNull(ringAgreement);
        _pool = pool;
        _gate = gate;
        _clientIdResolver = clientIdResolver;
        _ringAgreement = ringAgreement;
        _mutationReplay = mutationReplay;
    }

    internal Task<TryAddAsyncResponse> AddEntryIfAbsentAsync(
        string owner,
        TryAddEntryAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.TryAdd,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.TryAddEntry, r, TryAddAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<GetDistributedAsyncResponse> GetDistributedAsync(
        string owner,
        GetDistributedAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Get,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.GetDistributed, r, GetDistributedAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<GetEntryAsyncResponse> GetEntryAsync(
        string owner,
        GetEntryAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.GetEntry,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.GetEntry, r, GetEntryAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<GetExpirationAsyncResponse> GetExpirationAsync(
        string owner,
        GetExpirationAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.GetEntry,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.GetExpiration, r, GetExpirationAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<GetOrAddAsyncResponse> GetOrAddAsync(
        string owner,
        GetOrAddAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.TryAdd,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.GetOrAdd, r, GetOrAddAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<GetValueAsyncResponse> GetValueAsync(
        string owner,
        GetValueAsyncRequest request,
        CancellationToken cancellationToken,
        bool resp = false,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null)
    {
        Func<IPeerClient, GetValueAsyncRequest, ServerDeadlineBudget?, CancellationToken, Task<GetValueAsyncResponse>> send = resp
            ? static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.GetRespValue, r, GetValueAsyncResponse.Parser, budget, ct)
            : static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.GetValue, r, GetValueAsyncResponse.Parser, budget, ct);
        return ForwardAsync(owner, CacheOperationNames.Get, request, send, deadlineBudget, context, cancellationToken);
    }

    internal Task<RefreshDistributedAsyncResponse> RefreshDistributedAsync(
        string owner,
        RefreshDistributedAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Touch,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.RefreshDistributed, r, RefreshDistributedAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<RemoveAsyncResponse> RemoveAsync(
        string owner,
        RemoveAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Remove,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.Remove, r, RemoveAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<RemoveExpirationAsyncResponse> RemoveExpirationAsync(
        string owner,
        RemoveExpirationAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.RemoveExpiration,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.RemoveExpiration, r, RemoveExpirationAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<UpdateAsyncResponse> ReplaceEntryIfPresentAsync(
        string owner,
        SetEntryAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Update,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.ReplaceEntryIfPresent, r, UpdateAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<SetAsyncResponse> SetDistributedAsync(
        string owner,
        SetDistributedAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Set,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.SetDistributed, r, SetAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<SetAsyncResponse> SetEntryAsync(
        string owner,
        SetEntryAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Set,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.SetEntry, r, SetAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<TouchAsyncResponse> TouchAsync(
        string owner,
        TouchAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Touch,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.Touch, r, TouchAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    internal Task<UpdateAsyncResponse> UpdateAsync(
        string owner,
        UpdateAsyncRequest request,
        CancellationToken cancellationToken,
        ServerDeadlineBudget? deadlineBudget = null,
        ICacheRequestContext? context = null) => ForwardAsync(
        owner,
        CacheOperationNames.Update,
        request,
        static (client, r, budget, ct) => PeerDeadline.SendAsync(client, PeerOperation.Update, r, UpdateAsyncResponse.Parser, budget, ct),
        deadlineBudget,
        context,
        cancellationToken);

    private static ServerCallException CreatePoolDisposedUnavailable() => new(FrameStatus.Unavailable, "ServerPeer client pool is disposed.");

    private async Task<TResponse> ForwardAsync<TRequest, TResponse>(
        string owner,
        string operation,
        TRequest request,
        Func<IPeerClient, TRequest, ServerDeadlineBudget?, CancellationToken, Task<TResponse>> call,
        ServerDeadlineBudget? deadlineBudget,
        ICacheRequestContext? context,
        CancellationToken cancellationToken)
    {
        var (decision, lease) = await InboundAdmission.AcquireIfNeededAsync(_gate, CacheOperationNames.CacheTransport, operation, _clientIdResolver, context, cancellationToken)
                                                      .ConfigureAwait(false);
        if (!decision.IsAccepted)
            throw ServerOpContract.TooManyRequests(decision.RejectReason ?? "unknown");

        // The call policy may make several attempts and rethrows only the last failure, so every attempt is recorded: a forward is reported as
        // unreachable only when no attempt connected.
        var attempts = new ConnectAttempts(PreventsReplay(request, context));
        using (lease)
        {
            try
            {
                // A concurrent pool disposal can dispose the policy between the lookups and the execution; both surface as the pool-disposed failure.
                var client = _pool.ForNode(owner);
                return await _pool.PolicyFor(owner).ExecuteAsync(
                    (Client: client, Request: request, Call: call, Attempts: attempts, Budget: deadlineBudget),
                    static (s, ct) => new ValueTask<TResponse>(s.Attempts.RunAsync(s.Call, s.Client, s.Request, s.Budget, ct)),
                    cancellationToken,
                    deadlineBudget).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                throw CreatePoolDisposedUnavailable();
            }
            catch (ServerCallException ex)
            {
                // Only a failure of this client carries its cause; a status the owner sent never does. A failed connect sent nothing, whatever
                // status the client gave it: a failed TLS handshake surfaces as Internal, not Unavailable.
                if (attempts.NoneConnected && OwnerUnreachableFailure.IsConnectFailure(ex.InnerException))
                    throw OwnerUnreachableFailure.Create(ex.InnerException!);

                // The owner refused because its ring differs from this node: fence this node too, then relay the refusal with its trailers.
                if (RingMismatchFailure.IsMismatch(ex))
                    _ringAgreement.ReportOutboundMismatch(owner);

                throw;
            }
            catch (Exception ex) when (ex is HttpRequestException or IOException)
            {
                // Any other transport failure may follow a request the owner already received, so it is not reported as unreachable.
                throw attempts.NoneConnected && OwnerUnreachableFailure.IsConnectFailure(ex)
                    ? OwnerUnreachableFailure.Create(ex)
                    : new ServerCallException(FrameStatus.Unavailable, $"The connection to key owner '{owner}' failed after the call may have reached it.");
            }
        }
    }

    private bool PreventsReplay<TRequest>(TRequest request, ICacheRequestContext? context) => request switch
    {
        GetEntryAsyncRequest or GetExpirationAsyncRequest or GetValueAsyncRequest => false,

        // Ordinary adapter reads can fetch the current value again. Direct calls fence ambiguous renewals.
        GetDistributedAsyncRequest => context?.ClusterDirectHint != null || context is { ReportUnknownMutationOutcome: true },
        _ => !_mutationReplay || context is { Forwarded: false, ReportUnknownMutationOutcome: true },
    };

    /// <summary>Records whether any attempt of one forward failed other than by failing to connect, so the request may have reached the target.</summary>
    /// <remarks>The call policy runs the attempts one after another; the flag only ever goes from unset to set.</remarks>
    [ThreadSafe]
    private sealed class ConnectAttempts
    {
        private readonly bool _preventReplay;
        private int _connected;

        internal ConnectAttempts(bool preventReplay)
        {
            _preventReplay = preventReplay;
        }

        /// <summary>Gets a value indicating whether every failed attempt so far failed to connect, so none of them sent the request.</summary>
        internal bool NoneConnected => Volatile.Read(ref _connected) == 0;

        /// <summary>Runs one attempt and records a failure that may follow a sent request.</summary>
        /// <typeparam name="TRequest">The request type.</typeparam>
        /// <typeparam name="TResponse">The response type.</typeparam>
        /// <param name="call">Starts the call.</param>
        /// <param name="client">The client of the target.</param>
        /// <param name="request">The request.</param>
        /// <param name="deadlineBudget">The budget shared by all attempts.</param>
        /// <param name="cancellationToken">The attempt cancellation token.</param>
        /// <returns>The response.</returns>
        /// <exception cref="ServerCallException">The peer call failed.</exception>
        internal async Task<TResponse> RunAsync<TRequest, TResponse>(
            Func<IPeerClient, TRequest, ServerDeadlineBudget?, CancellationToken, Task<TResponse>> call,
            IPeerClient client,
            TRequest request,
            ServerDeadlineBudget? deadlineBudget,
            CancellationToken cancellationToken)
        {
            try
            {
                return await call(client, request, deadlineBudget, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!OwnerUnreachableFailure.IsConnectFailure(ex is ServerCallException rpc ? rpc.InnerException : ex))
            {
                Volatile.Write(ref _connected, 1);
                if (_preventReplay && IsOutcomeUncertain(ex))
                    throw ServerOpContract.CommitOutcomeUnknown().ToServerCallException();
                throw;
            }
        }

        private static bool IsOutcomeUncertain(Exception error) => error switch
        {
            ServerCallException rpc => IsRpcOutcomeUncertain(rpc),
            OperationCanceledException or HttpRequestException or IOException => true,
            _ => false,
        };

        private static bool IsPreExecutionRefusal(string detail) => string.Equals(detail, ServerOpContract.NoLeaderAuthorityDetail, StringComparison.Ordinal) ||
                                                                    string.Equals(detail, ServerOpContract.NoWriteMajorityDetail, StringComparison.Ordinal) ||
                                                                    string.Equals(detail, ServerOpContract.LeaderChangedDetail, StringComparison.Ordinal) ||
                                                                    string.Equals(detail, ServerOpContract.ReadIndexUnappliedDetail, StringComparison.Ordinal) || string.Equals(
                                                                        detail,
                                                                        ServerOpContract.ReadQuorumUnconfirmedDetail,
                                                                        StringComparison.Ordinal);

        private static bool IsRpcOutcomeUncertain(ServerCallException rpc) =>
            rpc.StatusCode is FrameStatus.Unavailable or FrameStatus.Cancelled or FrameStatus.DeadlineExceeded or FrameStatus.Internal or FrameStatus.DataLoss &&
            !RingMismatchFailure.IsRefusal(rpc) && !StaleRouteSignals.TryReadStale(rpc, out _) && !IsPreExecutionRefusal(rpc.Message);
    }
}
