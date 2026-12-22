using System;
using System.Buffers;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Errors;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Resp;

internal sealed partial class CacheCommands
{
    internal async Task<RespForwardReply> ExecuteForwardedAsync(RespForwardFrame frame, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var budget = ServerDeadlineBudget.Start(new DateTime(frame.DeadlineUtcTicks, DateTimeKind.Utc), _clock)
            .CappedAt(RpcAttemptTimeout.OperationDeadline);
        var left = budget.Remaining;
        if (left <= TimeSpan.Zero || _authority is not IRespRangeAuthority { UsesRanges: true })
            return EncodeReply(RetrySlot);

        using var deadline = new TimedCancellation(left, _clock, token);
        using var request = new RequestReader();
        using var input = new MemoryStream(frame.Command, writable: false);
        if (await request.ReadAsync(input, deadline.Token).ConfigureAwait(false) != ParseStatus.Done ||
            request.HasFollowingBytes || input.Position != input.Length)
            return EncodeReply(Response.Syntax);

        var operation = Identify(request);
        if (operation == BinaryOperation.Unspecified || IsMutation(operation) != (frame.OperationId.Length != 0))
            return EncodeReply(Response.Syntax);

        AuthenticatedConnection? identity = null;
        if (_validator != null)
        {
            if (frame.Credential == null)
                return EncodeReply(Response.NoAuth);
            if (!_validator.TryEnter())
                return EncodeReply(Response.Busy);
            try
            {
                identity = await _validator.ValidateAsync(frame.Credential, null, static () => { }, deadline.Token).ConfigureAwait(false);
            }
            finally
            {
                _validator.Exit();
            }

            if (identity == null)
                return EncodeReply(Response.NoAuth);
        }
        else if (frame.Credential != null)
        {
            return EncodeReply(Response.NoAuth);
        }

        var response = await ExecuteAsync(operation, request, frame.ConnectionId, identity, false, deadline.Token,
            forwarded: frame, remaining: budget).ConfigureAwait(false);
        return EncodeReply(response);
    }

    private static RespForwardReply EncodeReply(Response response)
    {
        var buffer = new ArrayBufferWriter<byte>(response.SizeHint);
        response.AppendTo(buffer, false);
        return new RespForwardReply { Payload = buffer.WrittenSpan.ToArray() };
    }

    private static bool IsMutation(BinaryOperation operation) =>
        operation is not (BinaryOperation.GetValue or BinaryOperation.GetExpiration);

    private async ValueTask<Response> ExecuteRangeAsync(
        IRespRangeAuthority ranges, BinaryOperation operation, RequestReader request, CacheRequestContext call,
        string? credential, RespForwardFrame? forwarded, ServerDeadlineBudget budget)
    {
        var atomic = operation == BinaryOperation.AtomicRemove;
        if (atomic ? request.Count is < 3 or > (AtomicSlotContract.MaximumKeys + 1) : !HasValidArity(operation, request))
            return Response.Arity;

        var keys = new string[atomic ? request.Count - 1 : 1];
        for (var i = 0; i < keys.Length; i++)
        {
            var key = ReadKey(request[i + 1].Span);
            if (key == null)
                return InvalidKey;
            keys[i] = key;
        }

        var token = call.RequestAborted;
        if (forwarded == null)
            _routes?.RespRequests?.Add(1);
        var resolved = await ranges.ResolveRangeAsync(keys, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        if (resolved is not { } route || route.Hint.Range == null || budget.Remaining <= TimeSpan.Zero ||
            (forwarded != null && (route.Destination != null || forwarded.Hint != route.Hint)))
            return RetrySlot;

        var operationId = forwarded?.OperationId ?? (IsMutation(operation) ? RpcOperationIdentity.New() : string.Empty);
        if (route.Destination is { } node)
        {
            var frame = new RespForwardFrame
            {
                Hint = route.Hint,
                OperationId = operationId,
                ConnectionId = call.ConnectionId!,
                Credential = credential,
                Command = RespForwardCommand.EncodeCommand(request),
                DeadlineUtcTicks = (_clock.GetUtcNow() + budget.Remaining).UtcTicks,
            };
            token.ThrowIfCancellationRequested();
            try
            {
                var response = await ranges.ForwardAsync(node, frame, token).ConfigureAwait(false);
                return response.Payload.AsSpan().SequenceEqual("$-1\r\n"u8) ? default : Response.Encoded(response.Payload);
            }
            catch (ServerCallException error) when (
                error.StatusCode == FrameStatus.Unavailable && OwnerUnreachableFailure.IsConnectFailure(error.InnerException))
            {
                // The local transport proved that no request reached the peer.
                return RetrySlot;
            }
            catch (ServerCallException error) when (!IsMutation(operation) &&
                error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
            {
                // Never turn a lost read into a miss or resend it from this ingress.
                return RetrySlot;
            }
            catch (OperationCanceledException) when (!IsMutation(operation) && !token.IsCancellationRequested)
            {
                return RetrySlot;
            }
            catch (Exception error) when (!IsMutation(operation) && error is IOException or TimeoutException)
            {
                return RetrySlot;
            }
            catch (Exception error) when (IsMutation(operation) && error is IOException or OperationCanceledException or TimeoutException)
            {
                // A missing reply cannot distinguish a refusal from a committed mutation.
                return CommitOutcomeUnknown;
            }
        }

        call.DirectCall = new ClusterDirectCall { Operation = operation, Hint = route.Hint };
        call.RequiredLocalGroup = route.Hint.GroupId;
        call.Deadline = budget;
        if (!atomic)
            return await DispatchAsync(operation, request, call, false, operationId).ConfigureAwait(false);

        var remove = new AtomicRemoveRequest { CacheName = CacheName, OperationId = operationId };
        foreach (var key in keys)
            remove.Keys.Add(key);

        var context = new CacheRequestDispatcher.Request(call, budget, Task.CompletedTask, Forwarded: call.Forwarded, ReportUnknownMutationOutcome: true);
        var result = await _dispatch.AtomicRemoveAsync(remove, in context).ConfigureAwait(false);
        return result.Status == FrameStatus.Ok && result.Payload is AtomicRemoveResponse removed
            ? Response.Integer(removed.Removed)
            : FromStatus(request, result.Status, result.Payload as BinaryCallError, true, "atomic");
    }
}
