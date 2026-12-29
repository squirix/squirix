using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Transport;

namespace Squirix.Clustering;

/// <summary>Administers a dynamic cluster using the authenticated binary connection.</summary>
[SuppressMessage("Maintainability", "SQR0002", Justification = "The two public cluster facades expose one method per operation. Their implementation is split by responsibility.")]
public sealed partial class Cluster
{
    private readonly EndpointFailover _endpoints;
    private readonly IClientPool _pool;
    private string? _catalogNode;

    internal Cluster(IClientPool pool, EndpointFailover endpoints)
    {
        _pool = pool;
        _endpoints = endpoints;
    }

    /// <summary>Reads the capabilities supported by the connected server.</summary>
    /// <param name="cancellationToken">Cancels the read.</param>
    /// <returns>The supported features and limits.</returns>
    public Task<Capabilities> GetCapabilitiesAsync(CancellationToken cancellationToken = default) =>
        CallAsync<Guid?, Capabilities>(ClusterMethod.Capabilities, null, cancellationToken);

    /// <summary>Looks up a durable operation without starting or retrying it.</summary>
    /// <param name="query">The operation reference and optional consistency requirements.</param>
    /// <param name="cancellationToken">Cancels this lookup.</param>
    /// <returns>The recorded operation or the reason no record was returned.</returns>
    public Task<OperationResult> GetOperationAsync(OperationQuery query, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(query);
        return CallAsync<OperationQuery, OperationResult>(ClusterMethod.GetOperation, query, cancellationToken);
    }

    /// <summary>Reads a revision-pinned page of active and retained catalog operations.</summary>
    /// <param name="query">Filters and continuation. Repeat all filters on every page.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The selected operations or the reason the read was refused.</returns>
    public Task<PageResult<Operation>> GetOperationsAsync(PageQuery? query = null, CancellationToken cancellationToken = default) =>
        CallAsync<PageQuery, PageResult<Operation>>(ClusterMethod.GetOperations, query ?? new PageQuery(), cancellationToken);

    /// <summary>Reads active members in admission order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<PageResult<Member>> GetNodesAsync(PageQuery? query = null, CancellationToken cancellationToken = default) =>
        CallAsync<PageQuery, PageResult<Member>>(ClusterMethod.GetNodes, query ?? new PageQuery(), cancellationToken);

    /// <summary>Reads the metadata group followed by active data groups in catalog order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<PageResult<ReplicaGroup>> GetGroupsAsync(PageQuery? query = null, CancellationToken cancellationToken = default) =>
        CallAsync<PageQuery, PageResult<ReplicaGroup>>(ClusterMethod.GetGroups, query ?? new PageQuery(), cancellationToken);

    /// <summary>Reads published base intervals in key order at one catalog revision.</summary>
    /// <param name="query">Page size, identity and consistency requirements and optional continuation.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>The requested page or the reason the read was refused.</returns>
    public Task<RangesResult> GetRangesAsync(PageQuery? query = null, CancellationToken cancellationToken = default) =>
        CallAsync<PageQuery, RangesResult>(ClusterMethod.GetRanges, query ?? new PageQuery(), cancellationToken);

    /// <summary>Reads the published catalog through a fresh quorum barrier on the catalog leader.</summary>
    /// <remarks>On success, the revision and placement are available together. Replica observations remain local.</remarks>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A confirmed snapshot or the reason the read was refused. Never falls back to local state.</returns>
    public Task<ConfirmedSnapshotResult> GetConfirmedSnapshotAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default) =>
        CallAsync<Guid?, ConfirmedSnapshotResult>(ClusterMethod.GetConfirmedSnapshot, expectedClusterId, cancellationToken);

    /// <summary>Reads topology, placement and progress from a local checkpoint without contacting peers.</summary>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A snapshot on success or the reason the read was refused.</returns>
    public Task<SnapshotResult> GetSnapshotAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default) =>
        CallAsync<Guid?, SnapshotResult>(ClusterMethod.GetSnapshot, expectedClusterId, cancellationToken);

    /// <summary>Reads the topology through a fresh catalog quorum barrier. Replica observations remain local.</summary>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A confirmed topology or the reason the read was refused. Never falls back to local state.</returns>
    public Task<ConfirmedTopologyResult> GetConfirmedTopologyAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default) =>
        CallAsync<Guid?, ConfirmedTopologyResult>(ClusterMethod.GetConfirmedTopology, expectedClusterId, cancellationToken);

    /// <summary>Reads the local topology and replica observations without contacting peers.</summary>
    /// <param name="expectedClusterId">Optional persistent cluster identifier to check before reading.</param>
    /// <param name="cancellationToken">Cancels this read.</param>
    /// <returns>A local topology or the reason the read was refused.</returns>
    public Task<TopologyResult> GetTopologyAsync(Guid? expectedClusterId = null, CancellationToken cancellationToken = default) =>
        CallAsync<Guid?, TopologyResult>(ClusterMethod.GetTopology, expectedClusterId, cancellationToken);

    /// <summary>Watches local changes after a snapshot. A resynchronization marker ends the sequence and requires a new snapshot.</summary>
    /// <param name="cursor">The last rendered snapshot or processed event position.</param>
    /// <param name="cancellationToken">Cancels enumeration.</param>
    /// <returns>Observations in local publication order. Dispose the enumerator when finished.</returns>
    /// <exception cref="ArgumentException">The cursor is malformed.</exception>
    /// <exception cref="InvalidOperationException">Dynamic clustering is disabled or all 32 embedded subscriptions are occupied.</exception>
    public IAsyncEnumerable<ChangeEvent> WatchAsync(string cursor, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(cursor);
        cancellationToken.ThrowIfCancellationRequested();
        var separator = cursor.IndexOf(':', StringComparison.Ordinal);
        var index = -1;
        var invalid = separator <= 0 || !int.TryParse(cursor.AsSpan(0, separator), NumberStyles.None, CultureInfo.InvariantCulture, out index) ||
            index >= _endpoints.BootstrapNodes.Count || separator == cursor.Length - 1;
        return invalid
            ? throw new ArgumentException("Invalid subscription cursor.", nameof(cursor))
            : WatchCoreAsync(cursor[(separator + 1)..], index, cancellationToken);
    }

    internal async Task<OperationResult> ReadProgressAsync(string reference, CancellationToken token)
    {
        try
        {
            return await GetOperationAsync(reference, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException error) when (LostContact(error))
        {
            token.ThrowIfCancellationRequested();
            return new OperationResult { Status = ReadStatus.QuorumUnavailable };
        }
    }

    internal Task<CommandResult> SubmitRemoveNodeAsync(RemoveNodeRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return CommandAsync(ClusterMethod.RemoveNode, request, cancellationToken);
    }

    private static bool LostContact(SquirixTransportException error) =>
        CanSwitch(error) || error.StatusCode == CacheTransportStatusCode.Unknown;

    private static bool CanSwitch(SquirixTransportException error) =>
        error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded;

    private static bool ConfirmsLeader(object? result) => result is
        ConfirmedTopologyResult { IsSuccess: true } or ConfirmedSnapshotResult { IsSuccess: true } or
        OperationResult { IsConfirmed: true } or PageResult<Member> { IsConfirmed: true } or
        PageResult<ReplicaGroup> { IsConfirmed: true } or PageResult<Operation> { IsConfirmed: true } or
        RangesResult { IsConfirmed: true } or NodeResult { IsSuccess: true } or GroupResult { IsSuccess: true } or
        PlacementResult { IsSuccess: true } or PlacementHostResult { IsSuccess: true };

    private static bool IsFollower(object? result) => result switch
    {
        ConfirmedTopologyResult read => RetryRead(read.Status),
        ConfirmedSnapshotResult read => RetryRead(read.Status),
        OperationResult read => RetryRead(read.Status),
        PageResult<Member> read => RetryRead(read.Status),
        PageResult<ReplicaGroup> read => RetryRead(read.Status),
        PageResult<Operation> read => RetryRead(read.Status),
        RangesResult read => RetryRead(read.Status),
        NodeResult read => RetryRead(read.Status),
        GroupResult read => RetryRead(read.Status),
        PlacementResult read => RetryRead(read.Status),
        PlacementHostResult read => RetryRead(read.Status),
        _ => false,
    };

    private static bool RetryRead(ReadStatus status) => status is ReadStatus.NotCatalogLeader or ReadStatus.QuorumUnavailable or ReadStatus.CatalogNotReady;

    private static void PinPage(object? result, string node)
    {
        var cursor = result switch
        {
            PageResult<Member> page => page.Continuation,
            PageResult<ReplicaGroup> page => page.Continuation,
            PageResult<Operation> page => page.Continuation,
            RangesResult page => page.Continuation,
            _ => null,
        };
        cursor?.Source = node;
    }

    private async IAsyncEnumerable<ChangeEvent> WatchCoreAsync(string cursor, int index, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var change = await CallAsync<string, ChangeEvent?>(ClusterMethod.Watch, cursor, cancellationToken, _endpoints.BootstrapNodes[index]).ConfigureAwait(false);
            if (change == null)
                continue;

            var next = change.Cursor;
            if (next != null)
                change.Cursor = string.Create(CultureInfo.InvariantCulture, $"{index}:{next}");

            yield return change;
            if (next == null)
                yield break;

            cursor = next;
        }
    }

    private async Task<TResult> CallAsync<TRequest, TResult>(ClusterMethod method, TRequest value, CancellationToken token, string? source = null)
        where TResult : class?
    {
        token.ThrowIfCancellationRequested();
        var request = new AdministrationRequest
        {
            Version = 1,
            Method = Unsafe.BitCast<ClusterMethod, uint>(method),
            Payload = JsonSerializer.SerializeToUtf8Bytes(value, ClusterPayload.Type<TRequest>()),
        };
        var operation = ClusterPayload.Operation(method);
        var pinned = (value as PageQuery)?.Continuation?.Source ?? source;
        var first = pinned ?? Volatile.Read(ref _catalogNode) ?? _endpoints.ActiveNode;
        var deadline = _endpoints.BeginOperation(first);
        var candidates = _endpoints.BootstrapNodes;
        var attempts = operation == BinaryOperation.ClusterRead && pinned == null ? candidates.Count : 1;
        var index = 0;
        var node = first;
        var attempt = 1;
        while (true)
        {
            token.ThrowIfCancellationRequested();
            try
            {
                var options = new BinaryCallOptions(deadline.ForwardDeadlineUtc, token, token);
                var result = await SendAsync<TResult>(node, operation, request, options).ConfigureAwait(false);
                var stale = IsFollower(result);
                ForgetStaleNode(result, node, stale);
                if (!stale || attempt >= attempts)
                {
                    PinResult(result, node, pinned == null && ConfirmsLeader(result));
                    return result;
                }
            }
            catch (SquirixTransportException error) when (LostContact(error))
            {
                _ = Interlocked.CompareExchange(ref _catalogNode, null, node);
                if (attempt >= attempts || !CanSwitch(error))
                    throw;
            }

            if (string.Equals(candidates[index], first, StringComparison.Ordinal))
                index++;

            node = candidates[index++];
            attempt++;
        }
    }

    private void ForgetStaleNode(object? result, string node, bool stale)
    {
        if (stale || result is CommandResult { Code: CommandCode.NotCatalogLeader or CommandCode.QuorumUnavailable or CommandCode.CatalogNotReady or CommandCode.Unknown })
            _ = Interlocked.CompareExchange(ref _catalogNode, null, node);
    }

    private void PinResult(object? result, string node, bool remember)
    {
        if (remember)
            Volatile.Write(ref _catalogNode, node);

        PinPage(result, node);
        var cursor = result switch
        {
            ConfirmedSnapshotResult confirmed => confirmed.EventCursor,
            SnapshotResult local => local.EventCursor,
            _ => null,
        };
        if (cursor == null)
            return;

        for (var index = 0; index < _endpoints.BootstrapNodes.Count; index++)
        {
            if (string.Equals(_endpoints.BootstrapNodes[index], node, StringComparison.Ordinal))
            {
                var bound = string.Create(CultureInfo.InvariantCulture, $"{index}:{cursor}");
                if (result is SnapshotResult { Snapshot: null } page)
                    page.PageCursor = bound;
                else if (result is ConfirmedSnapshotResult { Snapshot: null } confirmedPage)
                    confirmedPage.PageCursor = bound;
                else if (result is SnapshotResult { Snapshot: { } snapshot })
                    snapshot.EventCursor = bound;
                else if (result is ConfirmedSnapshotResult { Snapshot: { } confirmedSnapshot })
                    confirmedSnapshot.Source.EventCursor = bound;
                return;
            }
        }
    }

    private async Task<TResult> SendAsync<TResult>(string node, BinaryOperation operation, AdministrationRequest request, BinaryCallOptions options)
        where TResult : class?
    {
        var client = _pool.ForNode(node).Client;
        var reply = await client.CallAsync(operation, request, AdministrationResponse.Parser, in options).ConfigureAwait(false);
        if (reply.Version != 1 || reply.Payload.Length > ClusterPayload.ResultLimit)
            throw new InvalidDataException("Unsupported cluster administration response.");

        var result = JsonSerializer.Deserialize(reply.Payload.Span, ClusterPayload.Type<TResult>());
        return result == null && operation != BinaryOperation.ClusterEvents ? throw new InvalidDataException("Empty cluster result.") : result!;
    }

    private async Task<CommandResult> CommandAsync<T>(ClusterMethod method, T request, CancellationToken token)
    {
        var probing = _endpoints.BootstrapNodes.Count > 1 && Volatile.Read(ref _catalogNode) == null;
        try
        {
            if (probing)
            {
                var probe = await GetNodesAsync(new PageQuery { Confirmed = true, Limit = 1 }, token).ConfigureAwait(false);
                if (!probe.IsConfirmed)
                    return Refused(probe.Status);
                probing = false;
            }

            return await CallAsync<T, CommandResult>(method, request, token).ConfigureAwait(false);
        }
        catch (SquirixTransportException error) when (LostContact(error))
        {
            token.ThrowIfCancellationRequested();
            return new CommandResult(probing || error.FailedBeforeSubmission ? CommandCode.QuorumUnavailable : CommandCode.Unknown);
        }
    }
}
