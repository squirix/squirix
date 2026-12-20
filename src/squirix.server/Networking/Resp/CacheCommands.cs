using System;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Resp;

/// <summary>Routes RESP cache commands and translates their results.</summary>
[Immutable]
internal sealed partial class CacheCommands
{
    internal const string CacheName = "resp";

    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private static readonly Response InvalidKey = Response.Encoded([.. "-ERR invalid cache key\r\n"u8]);
    private static readonly Response InvalidArgument = Response.Encoded([.. "-ERR invalid cache command argument\r\n"u8]);
    private static readonly Response PermissionDenied = Response.Encoded([.. "-NOPERM cache operation denied\r\n"u8]);
    private static readonly Response WrongType = Response.Encoded([.. "-WRONGTYPE operation against a key holding the wrong kind of value\r\n"u8]);
    private static readonly Response CommitOutcomeUnknown = Response.Encoded([.. "-ERR commit outcome unknown\r\n"u8]);
    private static readonly Response CrossSlot = Response.Encoded([.. "-CROSSSLOT Keys in request do not hash to the same slot\r\n"u8]);
    private static readonly Response RetrySlot = Response.Encoded([.. "-TRYAGAIN Slot transfer or election in progress\r\n"u8]);
    private static readonly Response Unavailable = Response.Encoded([.. "-ERR cache operation unavailable\r\n"u8]);
    private static readonly Response TooLarge = Response.Encoded([.. "-ERR cached value exceeds the RESP value limit\r\n"u8]);

    private readonly IServerLogger _logger;
    private readonly CacheRequestDispatcher _dispatch;
    private readonly TimeProvider _clock;
    private readonly NativeConnectionAuthenticationValidator? _validator;
    private readonly bool _mutationReplay;
    private readonly IRespSlotAuthority? _authority;
    private readonly OwnerRouteMetrics? _routes;

    internal CacheCommands(
        CacheRequestDispatcher dispatch,
        NativeConnectionAuthenticationValidator? validator,
        TimeProvider clock,
        bool mutationReplay,
        IServerLogger logger,
        IRespSlotAuthority? authority = null,
        OwnerRouteMetrics? routes = null)
    {
        _logger = logger;
        _dispatch = dispatch;
        _validator = validator;
        _clock = clock;
        _mutationReplay = mutationReplay;
        _authority = authority;
        _routes = routes;
    }

    internal static BinaryOperation Identify(RequestReader request) => request.Count switch
    {
        _ when request.IsCommand(0, "GET"u8) => BinaryOperation.GetValue,
        _ when request.IsCommand(0, "SET"u8) || request.IsCommand(0, "SETNX"u8) => WriteArguments.IdentifySet(request),
        _ when request.IsCommand(0, "SETEX"u8) || request.IsCommand(0, "PSETEX"u8) => BinaryOperation.SetEntry,
        > 2 when request.IsCommand(0, "DEL"u8) => BinaryOperation.AtomicRemove,
        _ when request.IsCommand(0, "DEL"u8) || request.IsCommand(0, "UNLINK"u8) => BinaryOperation.Remove,
        _ when request.IsCommand(0, "EXISTS"u8) || request.IsCommand(0, "TTL"u8) || request.IsCommand(0, "PTTL"u8) => BinaryOperation.GetExpiration,
        _ when IsExpirationChange(request) => request.Count == 3 && ExpirationArguments.IsImmediate(request[2].Span) ? BinaryOperation.Remove : BinaryOperation.Touch,
        _ when request.IsCommand(0, "PERSIST"u8) => BinaryOperation.RemoveExpiration,
        _ => BinaryOperation.Unspecified,
    };

    internal async ValueTask<Response> ExecuteAsync(
        BinaryOperation operation,
        RequestReader request,
        string connectionId,
        AuthenticatedConnection? identity,
        bool asking,
        CancellationToken cancellationToken,
        string? credential = null,
        RespForwardFrame? forwarded = null,
        ServerDeadlineBudget? remaining = null)
    {
        if (_validator != null && identity == null)
            return Response.NoAuth;

        var budget = remaining ?? new ServerDeadlineBudget(_clock, RpcAttemptTimeout.OperationDeadline, _clock.GetTimestamp());
        var scope = _validator?.CreateRequestScope();
        try
        {
            var call = new CacheRequestContext
            {
                ConnectionId = connectionId,
                Forwarded = forwarded != null,
                IsResp = true,
                Path = CacheOperationPaths.Get(operation),
                RequestAborted = cancellationToken,
                RequestServices = scope?.ServiceProvider,
            };
            var status = await AuthorizeAsync(operation, identity, call).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (status != FrameStatus.Ok)
                return FromStatus(request, status, null, false, "authorize");

            if (_authority is IRespRangeAuthority { UsesRanges: true } ranges)
            {
                if (asking)
                    return Response.Unknown;
                return await ExecuteRangeAsync(ranges, operation, request, call, credential, forwarded, budget).ConfigureAwait(false);
            }

            if (forwarded != null)
                return RetrySlot;

            if (asking)
                _routes?.RespAskingRequests?.Add(1);

            return await DispatchAsync(operation, request, call, asking).ConfigureAwait(false);
        }
        catch (ServerCallException error)
        {
            return FromStatus(request, error.StatusCode, error.Error, _authority != null, "exception");
        }
        catch (IOException error)
        {
            return ReportUnavailable(request, FrameStatus.Unavailable, "io", error.GetType().Name);
        }
        finally
        {
            if (scope is { } requestScope)
                await requestScope.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static bool IsRetryableDuringElection(string? detail) =>
        string.Equals(detail, ServerOpContract.LeaderChangedDetail, StringComparison.Ordinal) ||
        string.Equals(detail, ServerOpContract.NoLeaderAuthorityDetail, StringComparison.Ordinal) ||
        string.Equals(detail, ServerOpContract.NoWriteMajorityDetail, StringComparison.Ordinal) ||
        string.Equals(detail, ServerOpContract.ReadQuorumUnconfirmedDetail, StringComparison.Ordinal) ||
        string.Equals(detail, ServerOpContract.ReadIndexUnappliedDetail, StringComparison.Ordinal) ||
        string.Equals(detail, ServerOpContract.ExpirationPendingDetail, StringComparison.Ordinal);

    private static string FailureReason(BinaryCallError? error)
    {
        if (error == null)
            return "no-error-payload";

        // Never log arbitrary error text, keys, or trailer values.
        for (var index = 0; index < error.Trailers.Count; index++)
        {
            var trailer = error.Trailers[index];
            if (string.Equals(trailer.Key, StaleOwnerMarkers.ErrorCodeMetadataKey, StringComparison.Ordinal) &&
                (string.Equals(trailer.Text, StaleOwnerMarkers.StaleOwnerErrorCodeValue, StringComparison.Ordinal) ||
                 string.Equals(trailer.Text, StaleOwnerMarkers.StaleTermErrorCodeValue, StringComparison.Ordinal)))
                return trailer.Text;
        }

        return error.Detail switch
        {
            ClusterNativeRedirect.RouteUnavailable => "route-unavailable",
            ServerOpContract.OwnerUnreachableDetail => "owner-unreachable",
            ServerOpContract.RingFencedDetail => "ring-fenced",
            ServerOpContract.RingMismatchDetail => "ring-mismatch",
            "replica_apply_pending" => "apply-pending",
            "" => "empty-detail",
            _ => "unclassified",
        };
    }

    private static bool HasValidArity(BinaryOperation operation, RequestReader request) => operation switch
    {
        BinaryOperation.SetEntry or BinaryOperation.TryAddEntry or BinaryOperation.Update => request.Count >= 3,
        _ when IsExpirationChange(request) => request.Count == 3,
        _ => request.Count == 2,
    };

    private static bool IsExpirationChange(RequestReader request) => request.IsCommand(0, "EXPIRE"u8) || request.IsCommand(0, "PEXPIRE"u8);

    private static string? ReadKey(ReadOnlySpan<byte> keyBytes)
    {
        if (keyBytes.Length > CacheKeyValidator.MaxLength * 3)
            return null;
        try
        {
            var key = StrictUtf8.GetString(keyBytes);
            return CacheKeyValidator.TryValidate(key, out _) ? key : null;
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }

    private Response FromStatus(RequestReader request, FrameStatus status, BinaryCallError? error, bool dynamicCluster, string path) => status switch
    {
        FrameStatus.Unauthenticated => Response.NoAuth,
        FrameStatus.PermissionDenied => PermissionDenied,
        FrameStatus.InvalidArgument => InvalidArgument,
        FrameStatus.OutOfRange => TooLarge,
        FrameStatus.FailedPrecondition when string.Equals(error?.Detail, AtomicSlotContract.CrossSlotDetail, StringComparison.Ordinal) => CrossSlot,
        FrameStatus.ResourceExhausted => Response.Busy,
        FrameStatus.Unavailable when ServerOpContractClassifier.IsCommitOutcomeUnknownDetail(error?.Detail) => CommitOutcomeUnknown,
        FrameStatus.Unavailable when string.Equals(error?.Detail, ServerOpContract.SlotTransferInProgressDetail, StringComparison.Ordinal) => RetrySlot,
        FrameStatus.Unavailable when dynamicCluster && IsRetryableDuringElection(error?.Detail) => RetrySlot,
        _ => ReportUnavailable(request, status, path, FailureReason(error)),
    };

    private Response ValueReply(RequestReader request, WireMessage? payload) => payload switch
    {
        GetValueAsyncResponse { Found: false } => default,
        GetValueAsyncResponse { Value: { KindCase: CacheValue.KindOneofCase.BinaryValue } value } => Response.Bulk(value.BinaryValue),
        GetValueAsyncResponse => WrongType,
        GetExpirationAsyncResponse expiration when request.IsCommand(0, "EXISTS"u8) => Response.Integer(expiration.Found ? 1 : 0),
        GetExpirationAsyncResponse expiration => ExpirationArguments.ReadTtl(request, expiration),
        TouchAsyncResponse touch => Response.Integer(touch.Found ? 1 : 0),
        RemoveExpirationAsyncResponse persist => Response.Integer(persist.Found ? 1 : 0),
        RemoveAsyncResponse removed => Response.Integer(removed.Removed ? 1 : 0),
        TryAddAsyncResponse add when request.IsCommand(0, "SETNX"u8) => Response.Integer(add.Added ? 1 : 0),
        TryAddAsyncResponse add => add.Added ? Response.Ok : default,
        UpdateAsyncResponse replacement => replacement.Updated ? Response.Ok : default,
        SetAsyncResponse => Response.Ok,
        _ => ReportUnavailable(request, FrameStatus.Ok, "payload", "unexpected-reply"),
    };

    private Response ReportUnavailable(RequestReader request, FrameStatus status, string path, string reason)
    {
        if (_authority != null)
        {
            _ = Isolated.Run((_logger, request, status, path, reason, ranges: _authority is IRespRangeAuthority { UsesRanges: true }), static item =>
            {
                if (!item._logger.IsEnabled(ServerLogLevel.Warning))
                    return;

                var slot = !item.ranges && item.request.Count > 1 ? RedisHashSlot.GetSlot(item.request[1].Span) : -1;
                Events.OperationUnavailable.Write(item._logger, ServerLogLevel.Warning, null, (Identify(item.request), slot, item.path, item.status, item.reason));
            });
        }

        return Unavailable;
    }

    private Response Redirect(in RespSlotRoute route)
    {
        if (route.Address is not { } target)
            return RetrySlot;

        if (route.Kind == RespSlotRouteKind.Ask)
            _routes?.RespAskReplies?.Add(1);

        var kind = route.Kind == RespSlotRouteKind.Ask ? "ASK" : "MOVED";
        var message = string.Create(CultureInfo.InvariantCulture, $"-{kind} {route.Slot} {target.Host}:{target.Port}\r\n");
        return Response.Encoded(Encoding.UTF8.GetBytes(message));
    }

    private Response FromBinaryResult(RequestReader request, BinaryResponse result) =>
        result.Status == FrameStatus.Ok
            ? ValueReply(request, result.Payload)
            : FromStatus(request, result.Status, result.Payload as BinaryCallError, _authority != null, "dispatch");

    private async ValueTask<FrameStatus> AuthorizeAsync(BinaryOperation operation, AuthenticatedConnection? identity, CacheRequestContext call)
    {
        if (_validator == null)
            return FrameStatus.Ok;

        var status = await _validator.AuthorizeAsync(identity!, call, call.RequestAborted).ConfigureAwait(false);
        if (status != FrameStatus.Ok || operation != BinaryOperation.Update)
            return status;

        // SET XX replaces expiry and other entry metadata as well as the value.
        var fullEntry = new CacheRequestContext
        {
            ConnectionId = call.ConnectionId,
            Forwarded = call.Forwarded,
            IsResp = true,
            Path = CacheOperationPaths.Get(BinaryOperation.SetEntry),
            RequestAborted = call.RequestAborted,
            RequestServices = call.RequestServices,
        };
        return await _validator.AuthorizeAsync(identity!, fullEntry, call.RequestAborted).ConfigureAwait(false);
    }

    private async ValueTask<Response> DispatchAsync(BinaryOperation operation, RequestReader request, CacheRequestContext call, bool asking, string? operationId = null)
    {
        if (operation == BinaryOperation.AtomicRemove)
            return await RemoveAtomicAsync(request, call, asking).ConfigureAwait(false);

        if (!HasValidArity(operation, request))
            return Response.Arity;
        if (operation == BinaryOperation.GetValue && call.DirectCall == null && _dispatch.HasSoleOwner)
            return await ReadUtf8Async(request, call).ConfigureAwait(false);

        var key = ReadKey(request[1].Span);
        if (key == null)
            return InvalidKey;

        if (call.DirectCall == null && _authority != null)
        {
            var route = await _authority.ResolveAsync(CacheName, key, asking, call.RequestAborted).ConfigureAwait(false);
            if (route.Kind != RespSlotRouteKind.Local)
                return Redirect(in route);

            call.RequiredLocalGroup = route.LocalGroup;
        }

        var deadline = call.Deadline ?? new ServerDeadlineBudget(_clock, RpcAttemptTimeout.OperationDeadline, _clock.GetTimestamp());
        var context = new CacheRequestDispatcher.Request(call, deadline, Task.CompletedTask, Forwarded: call.Forwarded, ReportUnknownMutationOutcome: true);
        if (operation is BinaryOperation.SetEntry or BinaryOperation.TryAddEntry or BinaryOperation.Update)
            return await WriteAsync(request, key, context, operationId).ConfigureAwait(false);
        if (IsExpirationChange(request))
            return await ChangeExpirationAsync(request, key, context, operationId).ConfigureAwait(false);

        var result = operation switch
        {
            BinaryOperation.GetValue => await _dispatch.DispatchAsync(
                CacheOperationNames.Get,
                new GetValueAsyncRequest { CacheName = CacheName, Key = key },
                static (ops, input, token, context) => ops.Reads.GetRespValueAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false),
            BinaryOperation.GetExpiration => await _dispatch.DispatchAsync(
                CacheOperationNames.GetEntry,
                new GetExpirationAsyncRequest { CacheName = CacheName, Key = key },
                static (ops, input, token, context) => ops.Reads.GetExpirationAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false),
            BinaryOperation.Remove => await RemoveAsync(key, in context, operationId).ConfigureAwait(false),
            BinaryOperation.RemoveExpiration => await _dispatch.DispatchAsync(
                CacheOperationNames.RemoveExpiration,
                new RemoveExpirationAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId ?? NewOperationId() },
                static (ops, input, token, context) => ops.Mutations.RemoveExpirationAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false),
            _ => new BinaryResponse(FrameStatus.Unimplemented),
        };
        return FromBinaryResult(request, result);
    }

    private async ValueTask<Response> ReadUtf8Async(RequestReader request, CacheRequestContext call)
    {
        if (!CacheKeyValidator.TryPrepareUtf8(CacheName, request[1], out var key))
            return InvalidKey;

        var deadline = new ServerDeadlineBudget(TimeProvider.System, RpcAttemptTimeout.OperationDeadline, TimeProvider.System.GetTimestamp());
        var result = await _dispatch.DispatchAsync(
            CacheOperationNames.Get,
            key with { Destination = request.ReadBuffer },
            static (ops, input, token, context) => ops.Reads.GetRespValueUtf8Async(CacheName, input, context, token),
            new CacheRequestDispatcher.Request(call, deadline, Task.CompletedTask, ReportUnknownMutationOutcome: true)).ConfigureAwait(false);
        return FromBinaryResult(request, result);
    }

    private async ValueTask<Response> ChangeExpirationAsync(RequestReader request, string key, CacheRequestDispatcher.Request context, string? operationId)
    {
        if (!ExpirationArguments.TryReadDuration(request[2].Span, request.IsCommand(0, "EXPIRE"u8), _clock.GetUtcNow().UtcDateTime, out var duration))
            return ExpirationArguments.Invalid;

        var result = duration > TimeSpan.Zero
            ? await _dispatch.DispatchAsync(
                CacheOperationNames.Touch,
                new TouchAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId ?? NewOperationId(), Expiration = duration },
                static (ops, input, token, context) => ops.Mutations.TouchAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false)
            : await RemoveAsync(key, in context, operationId).ConfigureAwait(false);
        return FromBinaryResult(request, result);
    }

    private ValueTask<BinaryResponse> RemoveAsync(string key, in CacheRequestDispatcher.Request context, string? operationId) => _dispatch.DispatchAsync(
        CacheOperationNames.Remove,
        new RemoveAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId ?? NewOperationId() },
        static (ops, input, token, context) => ops.Mutations.RemoveAsync(input, token, context.Deadline, context),
        context);

    private async ValueTask<Response> WriteAsync(RequestReader request, string key, CacheRequestDispatcher.Request context, string? operationId)
    {
        var error = WriteArguments.Parse(request, _clock.GetUtcNow().UtcDateTime, out var args);
        if (error is { } failure)
            return failure;

        var entry = new CacheEntryWire
        {
            Value = CacheValue.FromOwnedBinary(request[args.ValueIndex].ToArray()),
            Expiration = args.Expiration,
        };
        operationId ??= NewOperationId();
        var result = args.Condition switch
        {
            WriteCondition.Absent => await _dispatch.DispatchAsync(
                CacheOperationNames.TryAdd,
                new TryAddEntryAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId, Entry = entry },
                static (ops, input, token, context) => ops.Mutations.AddEntryIfAbsentAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false),
            WriteCondition.Present => await _dispatch.DispatchAsync(
                CacheOperationNames.Update,
                new SetEntryAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId, Entry = entry },
                static (ops, input, token, context) => ops.Mutations.ReplaceEntryIfPresentAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false),
            _ => await _dispatch.DispatchAsync(
                CacheOperationNames.Set,
                new SetEntryAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId, Entry = entry },
                static (ops, input, token, context) => ops.Mutations.SetEntryAsync(input, token, context.Deadline, context),
                context).ConfigureAwait(false),
        };
        return FromBinaryResult(request, result);
    }

    private string NewOperationId() => _mutationReplay ? RpcOperationIdentity.New() : string.Empty;

    private static class Events
    {
        internal static readonly LogEvent OperationUnavailable = new(
            5013, nameof(OperationUnavailable), "RESP cache operation unavailable operation={Operation} slot={Slot} path={Path} status={Status} reason={Reason}");
    }
}
