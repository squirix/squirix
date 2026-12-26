using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Observability;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Transport;

namespace Squirix.Internal;

/// <summary>Routes single-node remote cache calls across bootstrap endpoints, failing over on transport-level errors.</summary>
/// <remarks>
/// A stale-term response reroutes at most once to another endpoint: the deposed endpoint may still
/// serve stale state, but the operation never bounces between endpoints. The logical state (including
/// the operation id) is passed through unchanged, so a rerouted mutation keeps its idempotency record.
/// Every operation runs under one absolute deadline: only its duration is fixed at construction, the instant is set
/// when the operation starts. It is shared between the reroute and the per-endpoint transport retries instead of
/// multiplying retry counters across layers. Its monotonic budget is passed explicitly to the call policy and
/// outgoing calls, which rebuild the transport deadline from the remaining time.
/// </remarks>
internal sealed class EndpointFailover
{
    private const string StaleTermDetail = "stale-term";

    private readonly IReadOnlyList<string> _bootstrapNodeIds;
    private readonly TimeSpan _operationDeadline;
    private int _activeIndex;

    /// <summary>Initializes a new instance of the <see cref="EndpointFailover" /> class.</summary>
    /// <param name="bootstrapNodeIds">The bootstrap endpoint node ids in failover order.</param>
    /// <param name="primaryNodeId">The node id of the endpoint tried first.</param>
    /// <param name="operationDeadline">The finite positive duration each operation may take in total.</param>
    /// <param name="timeProvider">
    /// The clock the operation deadline is computed and counted down on: the call policy measures the budget on its monotonic timestamp,
    /// and the deadline handed to the transport client is rebuilt from that budget and this clock's wall time. Production must pass
    /// <see cref="TimeProvider.System" />, because the transport converts the absolute deadline back into a timeout with the system clock.
    /// </param>
    internal EndpointFailover(IReadOnlyList<string> bootstrapNodeIds, string primaryNodeId, TimeSpan operationDeadline, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(bootstrapNodeIds);
        ArgumentNullException.ThrowIfNull(timeProvider);
        if (bootstrapNodeIds.Count == 0)
            throw new ArgumentException("At least one bootstrap node id is required.", nameof(bootstrapNodeIds));
        if (operationDeadline <= TimeSpan.Zero || operationDeadline == Timeout.InfiniteTimeSpan)
            throw new ArgumentOutOfRangeException(nameof(operationDeadline), operationDeadline, "The operation deadline must be a finite positive duration.");

        _bootstrapNodeIds = bootstrapNodeIds;
        _operationDeadline = operationDeadline;
        Clock = timeProvider;
        _activeIndex = ResolveActiveIndex(bootstrapNodeIds, primaryNodeId);
    }

    /// <summary>Gets the client clock: absolute expirations are given on it and operation deadlines count down on it.</summary>
    internal TimeProvider Clock { get; }

    internal string? SoleEndpoint => _bootstrapNodeIds.Count == 1 ? _bootstrapNodeIds[0] : null;

    internal DeadlineBudget BeginOperation(string node)
    {
        var budget = DeadlineBudget.Start((Clock.GetUtcNow() + _operationDeadline).UtcDateTime, Clock);
        if (IsExpired(in budget))
            ThrowIfExpired(in budget, node);
        return budget;
    }

    /// <summary>
    /// Executes the action with at most one stale-term reroute under the single absolute operation deadline shared
    /// with the per-endpoint transport retries.
    /// </summary>
    /// <typeparam name="TState">The logical operation state, preserved across the reroute.</typeparam>
    /// <typeparam name="TResult">The operation result type.</typeparam>
    /// <param name="action">The endpoint-bound operation.</param>
    /// <param name="state">The logical operation state, including the operation id.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The operation result.</returns>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<TResult> ExecuteAsync<TState, TResult>(
        Func<string, TState, DeadlineBudget, CancellationToken, ValueTask<TResult>> action,
        TState state,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(action);

        var deadlineUtc = Clock.GetUtcNow() + _operationDeadline;
        var budget = DeadlineBudget.Start(deadlineUtc.UtcDateTime, Clock);
        var startIndex = ActiveIndexSnapshot();
        Exception? lastFailure = null;
        var rerouted = false;

        for (var attempt = 0; attempt < _bootstrapNodeIds.Count; attempt++)
        {
            if (IsExpired(in budget))
                break;

            var nodeIndex = (startIndex + attempt) % _bootstrapNodeIds.Count;
            var nodeId = _bootstrapNodeIds[nodeIndex];
            var hasMoreEndpoints = attempt < _bootstrapNodeIds.Count - 1;

            try
            {
                var result = await action(nodeId, state, budget, cancellationToken).ConfigureAwait(false);
                if (nodeIndex != startIndex)
                    SetActiveIndex(nodeIndex);

                return result;
            }
            catch (SquirixTransportException ex) when (IsRetryableStaleTerm(ex, rerouted, hasMoreEndpoints))
            {
                rerouted = true;
                lastFailure = ex;
            }
            catch (SquirixTransportException ex) when (IsRetryableTransport(ex) && !CommitOutcomeUnknownDetail.Matches(ex.Status.Detail) && hasMoreEndpoints)
            {
                lastFailure = ex;
            }
            catch (HttpRequestException ex) when (CanFailOver(ex, hasMoreEndpoints))
            {
                lastFailure = ex;
            }
            catch (IOException ex) when (CanFailOver(ex, hasMoreEndpoints))
            {
                lastFailure = ex;
            }
        }

        // With no captured failure, the operation budget expired before the first endpoint attempt.
        if (lastFailure == null)
            ThrowIfExpired(in budget, _bootstrapNodeIds[startIndex]);

        throw lastFailure ?? new InvalidOperationException("Bootstrap endpoint failover failed without a captured exception.");
    }

    private static bool CanFailOver(Exception exception, bool hasMoreEndpoints) => hasMoreEndpoints && ConnectionRejectedException.Map(exception) == null;

    /// <summary>Determines whether the shared absolute deadline already passed.</summary>
    /// <param name="budget">The single monotonic operation budget.</param>
    /// <returns><see langword="true" /> when the deadline already passed; otherwise <see langword="false" />.</returns>
    private static bool IsExpired(in DeadlineBudget budget) => budget.Remaining <= TimeSpan.Zero;

    /// <summary>Determines whether <paramref name="ex" /> authorizes the single stale-term reroute.</summary>
    /// <param name="ex">The transport exception from the attempted endpoint.</param>
    /// <param name="rerouted">Whether the single reroute was already consumed.</param>
    /// <param name="hasMoreEndpoints">Whether another endpoint remains to reroute to.</param>
    /// <returns><see langword="true" /> when a stale-term reroute may proceed; otherwise <see langword="false" />.</returns>
    private static bool IsRetryableStaleTerm(SquirixTransportException ex, bool rerouted, bool hasMoreEndpoints) => IsStaleTerm(ex) && !rerouted && hasMoreEndpoints;

    /// <summary>Determines whether <paramref name="ex" /> is a retryable transport failure.</summary>
    /// <param name="ex">The transport exception from the attempted endpoint.</param>
    /// <returns><see langword="true" /> for retryable transport status codes; otherwise <see langword="false" />.</returns>
    private static bool IsRetryableTransport(SquirixTransportException ex) => !ex.Status.PayloadTooLarge && ConnectionRejectedException.Map(ex) == null &&
                                                                              ex.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded
                                                                                  or CacheTransportStatusCode.Internal or CacheTransportStatusCode.ResourceExhausted;

    /// <summary>
    /// Determines whether <paramref name="ex" /> reports a stale term from a deposed endpoint.
    /// The detail mirrors the server refusal marker so the client reroutes without referencing the server assembly.
    /// </summary>
    /// <param name="ex">The transport exception from the attempted endpoint.</param>
    /// <returns><see langword="true" /> for a stale-term response; otherwise <see langword="false" />.</returns>
    private static bool IsStaleTerm(SquirixTransportException ex) =>
        ex.StatusCode == CacheTransportStatusCode.FailedPrecondition && string.Equals(ex.Status.Detail, StaleTermDetail, StringComparison.Ordinal);

    private static int ResolveActiveIndex(IReadOnlyList<string> bootstrapNodeIds, string primaryNodeId)
    {
        for (var i = 0; i < bootstrapNodeIds.Count; i++)
        {
            if (string.Equals(bootstrapNodeIds[i], primaryNodeId, StringComparison.Ordinal))
                return i;
        }

        throw new InvalidOperationException("Bootstrap primary node is not configured.");
    }

    /// <summary>Throws when the shared absolute deadline passed without a captured endpoint failure.</summary>
    /// <param name="budget">The single monotonic operation budget.</param>
    /// <param name="peer">The endpoint the operation would have used, recorded as the metric peer.</param>
    /// <exception cref="SquirixTransportException">Thrown when the deadline passed.</exception>
    private static void ThrowIfExpired(in DeadlineBudget budget, string peer)
    {
        if (!IsExpired(in budget))
            return;

        RpcTimeoutMetrics.TimeoutsTotal.Add(peer, "overall", "deadline_budget");
        throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.DeadlineExceeded, "Bootstrap failover deadline exceeded."));
    }

    private int ActiveIndexSnapshot() => Volatile.Read(ref _activeIndex);

    private void SetActiveIndex(int nodeIndex) => Volatile.Write(ref _activeIndex, nodeIndex);
}
