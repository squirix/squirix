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
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Resp;

internal sealed partial class CacheCommands
{
    internal async Task<RespForwardReply> ExecuteForwardedAsync(RespForwardFrame frame, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var budget = ServerDeadlineBudget.Start(new DateTime(frame.DeadlineUtcTicks, DateTimeKind.Utc), _clock).CappedAt(RpcAttemptTimeout.OperationDeadline);
        var left = budget.Remaining;
        if (Forwarding.Refusal(left, _authority) is { } refusal)
        {
            _ = _retry.Report("recipient", refusal, frame);
            return Forwarding.EncodeReply(in RetryRange);
        }

        using var deadline = new TimedCancellation(left, _clock, token);
        using var request = new RequestReader { ForwardDeadlineUtcTicks = frame.DeadlineUtcTicks };
        var input = new MemoryStream(frame.Command, false);
        await using var disposeInput = input.ConfigureAwait(false);
        if (await request.ReadAsync(input, deadline.Token).ConfigureAwait(false) != ParseStatus.Done || request.HasFollowingBytes || input.Position != input.Length)
            return Forwarding.EncodeReply(in Response.Syntax);

        var operation = Identify(request);
        if (operation == BinaryOperation.Unspecified || Forwarding.IsMutation(operation) != (frame.OperationId.Length != 0))
            return Forwarding.EncodeReply(in Response.Syntax);

        AuthenticatedConnection? identity = null;
        if (_validator != null)
        {
            if (frame.Credential == null)
                return Forwarding.EncodeReply(in Response.NoAuth);
            if (!_validator.TryEnter())
                return Forwarding.EncodeReply(in Response.Busy);
            try
            {
                identity = await _validator.ValidateAsync(frame.Credential, null, static () => { }, deadline.Token).ConfigureAwait(false);
            }
            finally
            {
                _validator.Exit();
            }

            if (identity == null)
                return Forwarding.EncodeReply(in Response.NoAuth);
        }
        else if (frame.Credential != null)
        {
            return Forwarding.EncodeReply(in Response.NoAuth);
        }

        var response = await ExecuteAsync(operation, request, frame.ConnectionId, identity, deadline.Token, forwarding: (frame, budget)).ConfigureAwait(false);
        return Forwarding.EncodeReply(in response);
    }

    private async ValueTask<Response> ExecuteRangeAsync(
        IRespRangeAuthority ranges,
        BinaryOperation operation,
        RequestReader request,
        CacheRequestContext call,
        string? credential,
        RespForwardFrame? forwarded,
        ServerDeadlineBudget budget)
    {
        var atomic = operation == BinaryOperation.AtomicRemove;
        if (atomic ? request.Count is < 3 or > AtomicSlotContract.MaximumKeys + 1 : !HasValidArity(operation, request))
            return Response.Arity;

        var keys = Forwarding.ReadKeys(request, atomic);
        if (keys == null)
            return InvalidKey;

        var token = call.RequestAborted;
        if (forwarded == null)
            _routes?.RespRequests?.Add(1);
        var resolved = await ranges.ResolveRangeAsync(keys, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        if (resolved is not { } route || route.Hint.Range == null)
            return _retry.Report("resolve", "no-range", forwarded, resolved);
        if (budget.Remaining <= TimeSpan.Zero)
            return _retry.Report("resolve", "deadline-expired", forwarded, route);
        if (forwarded != null && Forwarding.Rejection(forwarded, in route) is { } reason)
            return _retry.Report("recipient", reason, forwarded, route);

        var operationId = forwarded?.OperationId ?? (Forwarding.IsMutation(operation) ? RpcOperationIdentity.New() : string.Empty);
        if (route.Destination is { } node)
        {
            var frame = new RespForwardFrame
            {
                Hint = route.Hint,
                OperationId = operationId,
                ConnectionId = call.ConnectionId!,
                Credential = credential,
                Command = ForwardCommand.EncodeCommand(request),
                DeadlineUtcTicks = (_clock.GetUtcNow() + budget.Remaining).UtcTicks,
            };
            return await Forwarding.SendAsync(_retry, ranges, node, frame, operation, token).ConfigureAwait(false);
        }

        call.DirectCall = new ClusterDirectCall { Operation = operation, Hint = route.Hint };
        call.RequiredLocalGroup = route.Hint.GroupId;
        call.Deadline = budget;
        if (!atomic)
            return await DispatchAsync(operation, request, call, operationId).ConfigureAwait(false);

        var remove = new AtomicRemoveRequest { CacheName = CacheName, OperationId = operationId };
        remove.Keys.AddRange(keys);

        var context = new CacheRequestDispatcher.Request(call, budget, Task.CompletedTask, call.Forwarded, ReportUnknownMutationOutcome: true);
        var result = await _dispatch.AtomicRemoveAsync(remove, in context).ConfigureAwait(false);
        return result is { Status: FrameStatus.Ok, Payload: AtomicRemoveResponse removed }
            ? Response.Integer(removed.Removed)
            : FromStatus(request, result.Status, result.Payload as BinaryCallError, true, "atomic");
    }

    private static class Forwarding
    {
        internal static RespForwardReply EncodeReply(in Response response)
        {
            var buffer = new ArrayBufferWriter<byte>(response.SizeHint);
            response.AppendTo(buffer, false);
            return new RespForwardReply { Payload = [.. buffer.WrittenSpan] };
        }

        internal static bool IsMutation(BinaryOperation operation) => operation is not (BinaryOperation.GetValue or BinaryOperation.GetExpiration);

        internal static string[]? ReadKeys(RequestReader request, bool atomic)
        {
            var keys = new string[atomic ? request.Count - 1 : 1];
            for (var i = 0; i < keys.Length; i++)
            {
                var key = ReadKey(request[i + 1].Span);
                if (key == null)
                    return null;
                keys[i] = key;
            }

            return keys;
        }

        internal static string? Refusal(TimeSpan left, IRespRangeAuthority? authority) => left.Ticks switch
        {
            <= 0 => "deadline-expired",
            _ when authority == null => "no-authority",
            _ => null,
        };

        internal static string? Rejection(RespForwardFrame frame, in RespRangeRoute route) => route.Destination switch
        {
            not null => "not-local",
            _ when frame.Hint != route.Hint => "hint-mismatch",
            _ => null,
        };

        internal static async ValueTask<Response> SendAsync(
            RetryLog retry,
            IRespRangeAuthority ranges,
            string node,
            RespForwardFrame frame,
            BinaryOperation operation,
            CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            try
            {
                var response = await ranges.ForwardAsync(node, frame, token).ConfigureAwait(false);
                if (response.Payload.AsSpan().StartsWith("-TRYAGAIN "u8))
                    _ = retry.Report("forward", "peer-reply", frame, destination: node);

                return response.Payload.AsSpan().SequenceEqual("$-1\r\n"u8) ? default : Response.Encoded(response.Payload);
            }
            catch (ServerCallException error) when (error.StatusCode == FrameStatus.Unavailable && OwnerUnreachableFailure.IsConnectFailure(error.InnerException))
            {
                // The local transport proved that no request reached the peer.
                return retry.Report("forward", "connect-failed", frame, destination: node);
            }
            catch (ServerCallException error) when (!IsMutation(operation) && error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
            {
                // Never turn a lost read into a miss or resend it from this ingress.
                return retry.Report("forward", Enum.GetName(error.StatusCode)!, frame, destination: node);
            }
            catch (OperationCanceledException) when (!IsMutation(operation) && !token.IsCancellationRequested)
            {
                return retry.Report("forward", "peer-canceled", frame, destination: node);
            }
            catch (Exception error) when (!IsMutation(operation) && error is IOException or TimeoutException)
            {
                return retry.Report("forward", error.GetType().Name, frame, destination: node);
            }
            catch (Exception error) when (IsMutation(operation) && error is IOException or OperationCanceledException or TimeoutException)
            {
                // A missing reply cannot distinguish a refusal from a committed mutation.
                return CommitOutcomeUnknown;
            }
        }
    }
}
