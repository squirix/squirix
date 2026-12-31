using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Binary;

internal static class SessionProtocol
{
    internal static Func<SessionConnection, Task> Create(IServiceProvider services, bool mutationReplay, Guid clusterId)
    {
        var validator = services.Find<NativeConnectionAuthenticationValidator>();
        var auth = new ConnectionAuthenticationMiddleware(connection => ServeAsync(connection, services, validator), validator, TimeProvider.System);
        var accepted = mutationReplay ? Frames.AcceptedWithMutationReplay : Frames.Accepted;
        var reply = clusterId == Guid.Empty ? new byte[1] : new byte[1 + Frames.ClusterIdBytes];
        reply[0] = accepted;
        if (clusterId != Guid.Empty)
        {
            reply[0] |= Frames.ClusterMode;
            _ = clusterId.TryWriteBytes(reply.AsSpan(1), true, out _);
        }

        return connection => AcceptAsync(connection, auth, services, validator != null, reply);
    }

    private static async Task AcceptAsync(
        SessionConnection connection,
        ConnectionAuthenticationMiddleware authenticate,
        IServiceProvider services,
        bool requiresCredentials,
        byte[] accepted)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(connection.ConnectionClosed, connection.CloseRequested);
        using var timeout = new TimedCancellation(TimeSpan.FromSeconds(5), TimeProvider.System, stop.Token);
        var (hasPreface, mode) = await ReadPrefaceAsync(connection.Transport.Input, timeout.Token).ConfigureAwait(false);
        if (!hasPreface)
            return;
        var credentials = mode & ~Frames.ExtendedMode;
        var allowed = credentials == 1 ? requiresCredentials : credentials == 0 && !requiresCredentials;
        var writer = connection.Transport.Output;
        if (allowed)
            accepted.AsSpan().CopyTo(writer.GetSpan(accepted.Length));
        else
            writer.GetSpan(1)[0] = Frames.Rejected;
        writer.Advance(allowed ? accepted.Length : 1);
#if SQUIRIX_RPC_TRACE
        var trace = AppContext.GetData("Squirix.RpcTrace") as Action<string, int, int, long>;
        trace?.Invoke("accept", connection.RemoteEndPoint?.Port ?? 0, -1, connection.LocalEndPoint?.Port ?? 0);
#endif
        _ = await writer.FlushAsync(timeout.Token).ConfigureAwait(false);
#if SQUIRIX_RPC_TRACE
        trace?.Invoke("flushed", connection.RemoteEndPoint?.Port ?? 0, -1, connection.LocalEndPoint?.Port ?? 0);
#endif
        if (!allowed)
            return;
        connection.SupportsExtendedFrames = (mode & Frames.ExtendedMode) != 0;
        if (credentials == 1)
            await authenticate.OnConnectionAsync(connection).ConfigureAwait(false);
        else
            await ServeAsync(connection, services, null).ConfigureAwait(false);
    }

    private static CacheRequestContext CreateRequestContext(
        SessionConnection connection,
        IServiceProvider? requestServices,
        int operationId,
        CancellationToken cancellationToken)
    {
        return new CacheRequestContext
        {
            Connection = connection,
            RequestServices = requestServices,
            RequestAborted = cancellationToken,
            Path = CacheOperationPaths.Get(operationId),
        };
    }

    private static byte? ParsePreface(ReadOnlySequence<byte> buffer)
    {
        Span<byte> preface = stackalloc byte[Frames.PrefaceBytes];
        buffer.Slice(0, preface.Length).CopyTo(preface);
        return BinaryPrimitives.ReadUInt32BigEndian(preface) == Frames.Preface ? preface[4] : null;
    }

    private static async ValueTask<FrameStatus> AuthorizeAsync(CallState state, CacheRequestContext call, CancellationToken token)
    {
        var failure = state.Validator == null ? FrameStatus.Ok : await state.Validator.AuthorizeAsync(state.Connection.Identity!, call, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        return failure;
    }

    private static void AssignWriteState(in ConnectionHandler.RequestFrame frame, int operationId, CacheRequestContext call)
    {
        if (frame.DedicatedBody is { } owned && Unsafe.BitCast<int, BinaryOperation>(operationId) == BinaryOperation.SetDistributed)
            call.SetDistributedBody(owned);

        if (frame.Write is { } write)
            call.Write = write;
    }

    private static bool IsAdministration(int id) =>
        Unsafe.BitCast<int, BinaryOperation>(id) is BinaryOperation.ClusterRead or BinaryOperation.ClusterCommand or BinaryOperation.ClusterEvents;

    private static async ValueTask<BinaryResponse> AdministerAsync(CallState state, CacheRequestContext call, int id, ReadOnlyMemory<byte> body, Task predecessor, CancellationToken token)
    {
        if (state.Administration == null || call.DirectCall != null)
            return new BinaryResponse(FrameStatus.PermissionDenied);
        await predecessor.WaitAsync(token).ConfigureAwait(false);
        return await state.Administration(Unsafe.BitCast<int, BinaryOperation>(id), body, state.Connection, token).ConfigureAwait(false);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<BinaryResponse> ProcessAsync(CallState state, ConnectionHandler.RequestFrame frame, ReadOnlyMemory<byte> body, TimeSpan elapsed, Task predecessor)
    {
        var timeout = TimeSpan.FromMilliseconds(Math.Min(frame.Control & 0xffff, RpcAttemptTimeout.OperationDeadline.TotalMilliseconds)) - elapsed;
#if SQUIRIX_RPC_TRACE
        var trace = AppContext.GetData("Squirix.RpcTrace") as Action<string, int, int, long>;
        var port = state.Connection.RemoteEndPoint?.Port ?? 0;
        trace?.Invoke("dispatch", port, frame.Id, timeout.Ticks / TimeSpan.TicksPerMillisecond);
#endif
        if (timeout <= TimeSpan.Zero)
            return new BinaryResponse(FrameStatus.DeadlineExceeded);
        var operationId = Frames.ReadOperationId(frame.Control);
        var budget = new ServerDeadlineBudget(TimeProvider.System, timeout, TimeProvider.System.GetTimestamp());
        using var deadline = state.Deadlines.Start(timeout);
        var scope = state.Validator?.CreateRequestScope();
        try
        {
            var call = CreateRequestContext(state.Connection, scope?.ServiceProvider, operationId, deadline.Token);
            if (Unsafe.BitCast<int, BinaryOperation>(operationId) == BinaryOperation.ClusterCall && !TryUnwrapDirect(call, frame.Control, ref body, out operationId))
                return new BinaryResponse(FrameStatus.InvalidArgument);

            var failure = await AuthorizeAsync(state, call, deadline.Token).ConfigureAwait(false);
            if (failure != FrameStatus.Ok)
                return new BinaryResponse(failure);
            if (call.ClusterDirectHint == null && !TryReadTrace(call, frame.Control, ref body))
                return new BinaryResponse(FrameStatus.InvalidArgument);

            if (IsAdministration(operationId))
                return await AdministerAsync(state, call, operationId, body, predecessor, deadline.Token).ConfigureAwait(false);

            AssignWriteState(in frame, operationId, call);
            var callContext = new CacheRequestDispatcher.Request(call, budget, predecessor, ValueBytes: frame.ValueBytes, ReportUnknownMutationOutcome: call.ClusterDirectHint != null, Names: state.Connection.Names);
#if SQUIRIX_RPC_TRACE
            trace?.Invoke("execute", port, frame.Id, operationId);
#endif
            var response = await state.Operations.ExecuteAsync(Unsafe.BitCast<int, BinaryOperation>(operationId), body, in callContext).ConfigureAwait(false);
#if SQUIRIX_RPC_TRACE
            trace?.Invoke("result", port, frame.Id, Unsafe.BitCast<FrameStatus, int>(response.Status));
#endif
            return response;
        }
        catch (ServerCallException error)
        {
            return new BinaryResponse(error.StatusCode, error.Error);
        }
        catch (InvalidDataException)
        {
            return new BinaryResponse(FrameStatus.InvalidArgument);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !state.Connection.ConnectionClosed.IsCancellationRequested)
        {
            return new BinaryResponse(FrameStatus.DeadlineExceeded);
        }
        finally
        {
#if SQUIRIX_RPC_TRACE
            trace?.Invoke("finished", port, frame.Id, deadline.IsCancellationRequested ? 1 : 0);
#endif
            if (scope is { } requestScope)
                await requestScope.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static async ValueTask<(bool HasPreface, byte Mode)> ReadPrefaceAsync(PipeReader reader, CancellationToken cancellationToken)
    {
        var result = await reader.ReadAtLeastAsync(Frames.PrefaceBytes, cancellationToken).ConfigureAwait(false);
        var buffer = result.Buffer;
        var consumed = buffer.Start;
        try
        {
            if (buffer.Length < Frames.PrefaceBytes)
                return default;

            var mode = ParsePreface(buffer);
            if (mode == null)
                return default;

            consumed = buffer.GetPosition(Frames.PrefaceBytes);
            return (true, mode.Value);
        }
        finally
        {
            reader.AdvanceTo(consumed, consumed);
        }
    }

    private static async Task ServeAsync(SessionConnection connection, IServiceProvider services, NativeConnectionAuthenticationValidator? validator)
    {
        if (validator != null && connection.Identity == null)
        {
            connection.Abort();
            return;
        }

        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(connection.ConnectionClosed, connection.CloseRequested);
        var operations = services.Require<CacheRequestDispatcher>();
        using var deadlines = new RequestDeadlines(TimeProvider.System, connection.ConnectionClosed);
        var administration = connection.IsEncrypted && validator != null
            ? services.Find<ClusterDispatch>()
            : null;
        var state = new CallState(connection, validator, operations, deadlines, administration);
        var log = services.Require<IServerLoggerFactory>().CreateLogger(ConnectionHandler.LogCategory);
        var handler = new ConnectionHandler(
            connection.Transport,
            connection.Abort,
            (frame, bytes, elapsed, predecessor) => ProcessAsync(state, frame, bytes, elapsed, predecessor),
            log,
            TimeProvider.System,
            connection.ConnectionClosed,
            connection.SupportsExtendedFrames ? services.Require<LargeCacheRequests>() : null)
        {
            PipelineWrites = operations.PipelineWrites,
        };
#if SQUIRIX_RPC_TRACE
        handler.TracePort = connection.RemoteEndPoint?.Port ?? 0;
#endif
        await handler.RunAsync(lifetime.Token).ConfigureAwait(false);
    }

    private static bool TryReadTrace(CacheRequestContext call, int control, ref ReadOnlyMemory<byte> body)
    {
        if ((control & Frames.TracedRequest) == 0)
            return true;

        var traced = BinaryTracedRequest.Parser.ParseBorrowed(body);
        if (traced.TraceParent.Length > Frames.MaxTraceParentLength || traced.TraceState.Length > Frames.MaxTraceStateLength)
            return false;

        call.TraceParent = traced.TraceParent;
        call.TraceState = traced.TraceState.Length == 0 ? null : traced.TraceState;
        body = traced.Payload;
        return true;
    }

    private static bool TryUnwrapDirect(CacheRequestContext call, int control, ref ReadOnlyMemory<byte> body, out int operationId)
    {
        operationId = 0;
        if (!TryReadTrace(call, control, ref body))
            return false;

        var direct = ClusterDirectCall.Parser.ParseBorrowed(body);
        operationId = Unsafe.BitCast<BinaryOperation, int>(direct.Operation);
        call.Path = CacheOperationPaths.Get(operationId);
        call.DirectCall = direct;
        body = direct.Body;
        return true;
    }

    private sealed record CallState(
        SessionConnection Connection,
        NativeConnectionAuthenticationValidator? Validator,
        CacheRequestDispatcher Operations,
        RequestDeadlines Deadlines,
        ClusterDispatch? Administration);
}
