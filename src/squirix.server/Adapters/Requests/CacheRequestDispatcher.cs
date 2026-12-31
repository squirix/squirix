using System;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Serialization.Wire;

namespace Squirix.Server.Adapters.Requests;

internal sealed class CacheRequestDispatcher
{
    private readonly CacheRequestAdmission _admission;
    private readonly IAtomicSlotRemove? _atomicRemove;
    private readonly ServerCallCorrelation _correlation;
    private readonly BinaryCallObserver? _observer;
    private readonly RoutedCacheOperations<StoredValue> _operations;
    private readonly IClusterKeyScan? _scan;
    private readonly IClusterTopologyDiscovery? _topology;

    internal CacheRequestDispatcher(
        RoutedCacheOperations<StoredValue> operations,
        CacheRequestAdmission admission,
        ServerCallCorrelation correlation,
        BinaryCallObserver? observer = null,
        IClusterTopologyDiscovery? topology = null,
        IClusterKeyScan? scan = null,
        IAtomicSlotRemove? atomicRemove = null)
    {
        _operations = operations;
        _admission = admission;
        _correlation = correlation;
        _observer = observer;
        _topology = topology;
        _scan = scan;
        _atomicRemove = atomicRemove;
    }

    internal IRangeDemandMeter? Demand { private get; init; }

    internal MutationScheduler<SessionWrite, bool>? Writes { private get; init; }

    internal bool PipelineWrites => Writes != null && HasSoleOwner;

    internal bool HasSoleOwner => _operations.Reads.HasSoleOwner;

    internal ValueTask<BinaryResponse> AtomicRemoveAsync(AtomicRemoveRequest request, in Request context) => _atomicRemove == null
        ? ValueTask.FromResult(new BinaryResponse(FrameStatus.Unimplemented))
        : DispatchAsync(
            CacheOperationNames.Remove,
            (Remove: _atomicRemove, Request: request),
            static (_, input, token, call) => input.Remove.RemoveAsync(input.Request, call, token),
            context);

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<BinaryResponse> DispatchAsync<TRequest, TResponse>(
        string operationName,
        TRequest request,
        Func<RoutedCacheOperations<StoredValue>, TRequest, CancellationToken, CacheRequestContext, ValueTask<TResponse>> method,
        Request context)
        where TResponse : WireMessage
    {
        var call = context.Call;
        if (context.ValueBytes is { } bytes && (request is not WireMessage message || CacheWritePayload.Length(message) != bytes))
            return new BinaryResponse(FrameStatus.InvalidArgument);

        using var write = call.Write;
        if (write != null)
            await PrepareAsync(write, request, call).ConfigureAwait(false);

        // No backpressure permit or storage resource is held while waiting for the session prefix.
        if (!context.Predecessor.IsCompletedSuccessfully && write?.OrderedByKey != true)
            await WaitForPrefixAsync(write, context.Predecessor, call.RequestAborted).ConfigureAwait(false);
        call.RequestAborted.ThrowIfCancellationRequested();

        var path = call.Path;
        using var activity = ServerCallCorrelation.StartActivity(path, call.TraceParent, call.TraceState);
        call.LogScope = _correlation.CreateLogScope(path, activity);
        BinaryResponse response;
        try
        {
            call.Forwarded = context.Forwarded;
            call.ReportUnknownMutationOutcome = context.ReportUnknownMutationOutcome;
            response = await AdmitWithDeadlineAsync(operationName, request, method, context).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (call.DirectCall?.Operation == BinaryOperation.SetEntry &&
                                                error is { RefusedBeforeAppend: true, StatusCode: FrameStatus.Unavailable } && string.Equals(
                                                    error.Message,
                                                    ServerOpContract.ExpirationPendingDetail,
                                                    StringComparison.Ordinal))
        {
            // A plain SET checks relative time during preparation, before it takes a Raft index.
            response = new BinaryResponse(FrameStatus.Unavailable, new BinaryCallError { Detail = ClusterNativeRedirect.ExpiryNotStarted });
        }
        catch (ServerCallException error) when (call.ClusterDirectHint != null && (StaleRouteSignals.TryReadStale(error, out _) ||
                                                                                   (error.StatusCode == FrameStatus.Unavailable && string.Equals(
                                                                                       error.Message,
                                                                                       ServerOpContract.NoLeaderAuthorityDetail,
                                                                                       StringComparison.Ordinal))))
        {
            // This refusal precedes a local append, so the direct client can refresh and retry with the original operation ID.
            response = new BinaryResponse(FrameStatus.Unavailable, new BinaryCallError { Detail = ClusterNativeRedirect.RouteUnavailable });
        }
        catch (Exception error) when (error is ResourceExhaustedException or JournalCapacityExceededException or ServerOpIdMismatchException or SquirixException)
        {
            response = MapDispatchError(error);
        }

        _correlation.LogResult(call.LogScope, response.Status);
        return response;
    }

    internal ValueTask<BinaryResponse> ExecuteAsync(BinaryOperation operation, ReadOnlyMemory<byte> body, in Request context) => operation switch
    {
        BinaryOperation.SetEntry =>
            InvokeAsync(CacheOperationNames.Set, SetEntryAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.SetEntryAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.GetEntry =>
            InvokeAsync(CacheOperationNames.GetEntry, GetEntryAsyncRequest.Parser, static (ops, request, token, call) => ops.Reads.GetEntryAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.GetValue =>
            InvokeAsync(CacheOperationNames.Get, GetValueAsyncRequest.Parser, static (ops, request, token, call) => ops.Reads.GetValueAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.Remove =>
            InvokeAsync(CacheOperationNames.Remove, RemoveAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.RemoveAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.TryAddEntry =>
            InvokeAsync(CacheOperationNames.TryAdd, TryAddEntryAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.AddEntryIfAbsentAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.Touch =>
            InvokeAsync(CacheOperationNames.Touch, TouchAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.TouchAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.RemoveExpiration =>
            InvokeAsync(CacheOperationNames.RemoveExpiration, RemoveExpirationAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.RemoveExpirationAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.Update =>
            InvokeAsync(CacheOperationNames.Update, UpdateAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.UpdateAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.GetExpiration =>
            InvokeAsync(CacheOperationNames.GetEntry, GetExpirationAsyncRequest.Parser, static (ops, request, token, call) => ops.Reads.GetExpirationAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.GetOrAdd =>
            InvokeAsync(CacheOperationNames.GetOrAdd, GetOrAddAsyncRequest.Parser, static (ops, request, token, call) => ops.Mutations.GetOrAddAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.SetDistributed => InvokeDistributedSetAsync(body, in context),
        BinaryOperation.GetDistributed =>
            InvokeAsync(CacheOperationNames.Get, GetDistributedAsyncRequest.Parser, static (ops, request, token, call) => ops.Reads.GetDistributedAsync(request, token, call.Deadline, call), body, in context),
        BinaryOperation.ClusterTopology => DiscoverAsync(body, context.Call.RequestAborted),
        BinaryOperation.ClusterScan => ScanAsync(body, in context),
        BinaryOperation.AtomicRemove => AtomicRemoveAsync(AtomicRemoveRequest.Parser.ParseFrom(body.Span, context.Names), in context),
        BinaryOperation.RefreshDistributed =>
            InvokeAsync(CacheOperationNames.Touch, RefreshDistributedAsyncRequest.Parser, static (ops, request, token, call) => ops.Reads.RefreshDistributedAsync(request, token, call.Deadline, call), body, in context),
        _ => ValueTask.FromResult(new BinaryResponse(FrameStatus.Unimplemented, new BinaryCallError { Detail = "Unknown binary cache operation." })),
    };

    internal ValueTask<BinaryResponse> ExecuteOwnerAsync(PeerOperation peerOperation, BinaryOperation operation, ReadOnlyMemory<byte> body, in Request context) =>
        peerOperation switch
        {
            PeerOperation.ReplaceEntryIfPresent => InvokeAsync(
                CacheOperationNames.Update,
                SetEntryAsyncRequest.Parser,
                static (ops, request, token, call) => ops.Mutations.ReplaceEntryIfPresentAsync(request, token, call.Deadline, call),
                body,
                in context),
            PeerOperation.GetRespValue => InvokeAsync(
                CacheOperationNames.Get,
                GetValueAsyncRequest.Parser,
                static (ops, request, token, call) => ops.Reads.GetRespValueAsync(request, token, call.Deadline, call),
                body,
                in context),
            _ => ExecuteAsync(operation, body, in context),
        };

    private static RangeClientOutcome Classify(ServerCallException error) => error.Message switch
    {
        "range_namespace_grant_exhausted" => RangeClientOutcome.LocalGrant,
        "range_namespace_capacity_exhausted" => RangeClientOutcome.Capacity,
        ServerOpContract.CommitOutcomeUnknownDetail => RangeClientOutcome.Ambiguous,
        ServerOpContract.NoLeaderAuthorityDetail or ServerOpContract.LeaderChangedDetail => RangeClientOutcome.Refused,
        _ when StaleRouteSignals.TryReadStale(error, out _) => RangeClientOutcome.Refused,
        _ => error.RefusedBeforeAppend ? RangeClientOutcome.Refused : RangeClientOutcome.Failed,
    };

    private static BinaryResponse MapDispatchError(Exception error) => error switch
    {
        ResourceExhaustedException => BinaryResponse.FromError(ServerOpContract.MemoryPressure()),
        JournalCapacityExceededException => BinaryResponse.FromError(ServerOpContract.JournalDiskQuota()),
        ServerOpIdMismatchException => BinaryResponse.FromError(ServerOpContract.OperationIdReuseMismatch()),
        SquirixException failure => BinaryResponse.FromError(failure),
        _ => throw new ArgumentOutOfRangeException(nameof(error)),
    };

    private static long Measure<TRequest>(TRequest request, WireMessage? response)
    {
        try
        {
            var message = request switch
            {
                WireMessage single => single,
                ValueTuple<IAtomicSlotRemove, AtomicRemoveRequest> atomic => atomic.Item2,
                _ => null,
            };
            return message == null ? -1 : long.CreateChecked(message.CalculateSize()) + (response?.CalculateSize() ?? 0);
        }
        catch (Exception error) when (error is ArgumentException or InvalidOperationException or InvalidDataException or OverflowException)
        {
            return -1;
        }
    }

    private static ValueTask WaitForPrefixAsync(SessionWrite? write, Task predecessor, CancellationToken token) =>
        write?.PlainSet is { } key
            ? write.WaitForPrefixAsync(predecessor, key, token)
            : new ValueTask(predecessor.WaitAsync(token));

    private async ValueTask PrepareAsync<TRequest>(SessionWrite write, TRequest request, CacheRequestContext call)
    {
        var key = request switch
        {
            TryAddEntryAsyncRequest add => new CacheKey(add.CacheName, add.Key),
            SetEntryAsyncRequest set => new CacheKey(set.CacheName, set.Key),
            SetDistributedAsyncRequest distributed => new CacheKey(distributed.CacheName, distributed.Key),
            _ => throw new InvalidOperationException("Unexpected pipelined operation."),
        };
        if (!ServerCacheName.TryParsePublic(key.Namespace, out var canonical) || !CacheKeyValidator.TryValidate(key.Key, out _))
            return;

        var canonicalKey = new CacheKey(canonical, key.Key);
        await write.AcquireAsync(Writes!, canonicalKey, call.RequestAborted).ConfigureAwait(false);
        write.Entry = request switch
        {
            SetEntryAsyncRequest entry => entry.Entry.MapFromWire<StoredValue>(),
            TryAddEntryAsyncRequest insert => insert.Entry.MapFromWire<StoredValue>(),
            SetDistributedAsyncRequest message => RoutedCacheOperations<StoredValue>.PrepareDistributed(message, message.Value, call),
            _ => throw new InvalidOperationException("Unexpected pipelined operation."),
        };
        if (request is SetEntryAsyncRequest && write.Entry is { HasOptionalMetadata: false })
            write.PlainSet = canonicalKey;
        _observer?.Prepared?.Invoke(key.Key);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<BinaryResponse> AdmitWithDeadlineAsync<TRequest, TResponse>(
        string operationName,
        TRequest request,
        Func<RoutedCacheOperations<StoredValue>, TRequest, CancellationToken, CacheRequestContext, ValueTask<TResponse>> method,
        Request context)
        where TResponse : WireMessage
    {
        var call = context.Call;
        call.Deadline = context.Deadline;

        // Forwarded RESP and Native direct requests converge here only on local dispatch.
        var meter = call.ClusterDirectHint?.Range != null ? Demand : null;
        var started = meter == null ? 0 : Stopwatch.GetTimestamp();
        long queued = 0;
        var outcome = RangeClientOutcome.Failed;
        WireMessage? payload = null;
        try
        {
            var (decision, lease) = await _admission.AcquireAsync(operationName, call, call.RequestAborted).ConfigureAwait(false);
            if (meter != null)
                queued = Stopwatch.GetElapsedTime(started).Ticks;
            if (!decision.IsAccepted)
            {
                outcome = RangeClientOutcome.Refused;
                return BinaryResponse.FromError(ServerOpContract.TooManyRequests(decision.RejectReason ?? "unknown"));
            }

            using (lease)
            {
                var response = await InvokeAdmittedAsync(call, request, method).ConfigureAwait(false);
                outcome = RangeClientOutcome.Success;
                payload = response.Payload;
                return response;
            }
        }
        catch (SquirixException error) when (meter != null && error.Code == SquirixErrorCode.CommitOutcomeUnknown)
        {
            outcome = RangeClientOutcome.Ambiguous;
            throw;
        }
        catch (ServerCallException error) when (meter != null)
        {
            outcome = Classify(error);
            throw;
        }
        finally
        {
            if (meter != null && call.DirectCall is { Hint.Range: { } range } direct && Guid.TryParseExact(direct.Hint.GroupId, "N", out var group))
            {
                var elapsed = Stopwatch.GetElapsedTime(started).Ticks;
                var write = direct.Operation is not (BinaryOperation.GetEntry or BinaryOperation.GetValue or BinaryOperation.GetExpiration or BinaryOperation.GetDistributed);
                var bytes = outcome == RangeClientOutcome.Success ? Measure(request, payload) : 0;
                meter.Client(group, range.RangeId, range.Hash, write, bytes, (elapsed, queued), outcome);
            }
        }
    }

    private async ValueTask<BinaryResponse> DiscoverAsync(ReadOnlyMemory<byte> body, CancellationToken token)
    {
        if (_topology == null)
            return new BinaryResponse(FrameStatus.Unimplemented);

        var version = ClusterTopologyRequest.Parser.ParseBorrowed(body).Version;
        if (version != 2)
            return new BinaryResponse(FrameStatus.FailedPrecondition);

        var snapshot = await _topology.ReadAsync(token).ConfigureAwait(false);
        return snapshot switch
        {
            null => new BinaryResponse(FrameStatus.Unavailable),
            _ when snapshot.Version == version => new BinaryResponse(FrameStatus.Ok, snapshot),
            _ => new BinaryResponse(FrameStatus.FailedPrecondition),
        };
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<BinaryResponse> InvokeAdmittedAsync<TRequest, TResponse>(
        CacheRequestContext call,
        TRequest request,
        Func<RoutedCacheOperations<StoredValue>, TRequest, CancellationToken, CacheRequestContext, ValueTask<TResponse>> method)
        where TResponse : WireMessage
    {
        _admission.Grant(call);
        try
        {
            if (_observer != null)
                await _observer.EnterAsync(call).ConfigureAwait(false);
            var response = await method(_operations, request, call.RequestAborted, call).ConfigureAwait(false);
            return new BinaryResponse(FrameStatus.Ok, response);
        }
        finally
        {
            try
            {
                _observer?.Exit();
            }
            finally
            {
                call.SetAdmissionGate(null);
            }
        }
    }

    private ValueTask<BinaryResponse> InvokeAsync<TRequest, TResponse>(
        string operationName,
        WireParser<TRequest> parser,
        Func<RoutedCacheOperations<StoredValue>, TRequest, CancellationToken, CacheRequestContext, ValueTask<TResponse>> method,
        ReadOnlyMemory<byte> body,
        in Request context)
        where TRequest : WireMessage
        where TResponse : WireMessage => DispatchAsync(
        operationName,
        body.Length > Frames.MaxRequestBytes ? parser.ParseBorrowed(body, context.Names) : parser.ParseFrom(body.Span, context.Names),
        method,
        context);

    private ValueTask<BinaryResponse> InvokeDistributedSetAsync(ReadOnlyMemory<byte> body, in Request context) => DispatchAsync(
        CacheOperationNames.Set,
        SetDistributedAsyncRequest.Parser.ParseBorrowed(body, context.Names),
        static (ops, request, token, call) => ops.Mutations.SetDistributedAsync(request, token, call.Deadline, call),
        context);

    private ValueTask<BinaryResponse> ScanAsync(ReadOnlyMemory<byte> body, in Request context) => _scan == null
        ? ValueTask.FromResult(new BinaryResponse(FrameStatus.Unimplemented))
        : DispatchAsync(
            CacheOperationNames.Get,
            (Scan: _scan, Request: ClusterScanRequest.Parser.ParseFrom(body.Span, context.Names)),
            static (_, input, token, _) => input.Scan.ReadAsync(input.Request, token),
            context);

    internal readonly record struct Request(
        CacheRequestContext Call,
        ServerDeadlineBudget? Deadline,
        Task Predecessor,
        bool Forwarded = false,
        int? ValueBytes = null,
        bool ReportUnknownMutationOutcome = false,
        WireNameCache? Names = null);
}
