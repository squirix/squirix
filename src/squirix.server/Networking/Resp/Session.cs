using System;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Authentication;
using Squirix.Server.Attributes;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Resp;

/// <summary>Runs one RESP connection in request order.</summary>
internal sealed partial class Session
{
    private static readonly Response Pong = Response.Encoded([.. "+PONG\r\n"u8]);
    private static readonly Response ProtocolError = Response.Encoded([.. "-ERR invalid RESP request framing\r\n"u8]);
    private static readonly Response UnsupportedProtocol = Response.Encoded([.. "-NOPROTO unsupported protocol version\r\n"u8]);
    private static readonly Response UnsupportedDatabase = Response.Encoded([.. "-ERR only database 0 is supported\r\n"u8]);
    private static readonly Response AuthDisabled = Response.Encoded([.. "-ERR authentication is not configured\r\n"u8]);
    private static readonly TimeSpan FirstAuthenticationTimeout = TimeSpan.FromSeconds(5);
    private static readonly Response DeadlineExceeded = Response.Encoded([.. "-ERR operation deadline exceeded\r\n"u8]);

    private readonly NativeConnectionAuthenticationValidator? _validator;
    private readonly CacheCommands _cache;
    private readonly TimeProvider _clock;
    private readonly string _connectionId;
    private readonly Metadata _metadata;
    private readonly OwnerRouteMetrics? _routes;
    private RequestReader? _request;
    private AuthenticatedConnection? _identity;
    private string? _credential;
    private ITimer? _expiry;
    private CancellationTokenSource? _stopReading;
    private int _closeRequested;
    private bool _resp3;
    private SessionDeadline? _commands;
    private CancellationToken _connectionAbort;

    internal Session(
        NativeConnectionAuthenticationValidator? validator,
        CacheCommands cache,
        long id,
        TimeProvider clock,
        IClusterTopologyDiscovery? topology = null,
        OwnerRouteMetrics? routes = null)
    {
        _validator = validator;
        _clock = clock;
        _metadata = new Metadata(id, topology != null);
        _routes = topology == null ? null : routes;
        _cache = cache;
        _connectionId = string.Create(CultureInfo.InvariantCulture, $"resp:{id}");
    }

    private RequestReader Request => _request ?? ThrowHelper.Throw<RequestReader>(new InvalidOperationException("The RESP session has no active request reader."));

    internal async Task RunAsync(Stream stream, CancellationToken graceful, CancellationToken abort)
    {
        using var stopReading = new CancellationTokenSource();
        using var reading = CancellationTokenSource.CreateLinkedTokenSource(graceful, abort, stopReading.Token);
        using var firstAuthentication = _validator == null ? null : new TimedCancellation(FirstAuthenticationTimeout, _clock, reading.Token);
        using var request = new RequestReader();
        _request = request;
        _stopReading = stopReading;
        _connectionAbort = abort;
        try
        {
            while (!ReadingStopped(reading))
            {
                var authentication = _identity == null ? firstAuthentication : null;
                reading.CancelAfter(TimeSpan.FromMinutes(2));
                var status = await request.ReadAsync(stream, authentication?.Token ?? reading.Token).ConfigureAwait(false);
                if (status == ParseStatus.EndOfStream)
                    return;

                var response = await ExecuteFirstAsync(status, reading, authentication?.Token ?? abort).ConfigureAwait(false);
                if (authentication?.IsCancellationRequested == true)
                    return;

                if (authentication != null)
                {
                    await WriteAsync(stream, response, authentication.Token).ConfigureAwait(false);
                    if (_identity != null)
                        authentication.CancelAfter(Timeout.InfiniteTimeSpan);
                }
                else
                {
                    await WriteReadyResponsesAsync(stream, response, reading, abort).ConfigureAwait(false);
                }
            }
        }
        finally
        {
            _request = null;
            _commands?.Dispose();
            if (_expiry != null)
                await _expiry.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static async ValueTask FlushBatchAsync(Stream stream, ReplyBatch batch, CancellationToken cancellationToken)
    {
        using var writing = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        writing.CancelAfter(TimeSpan.FromSeconds(5));
        await stream.WriteAsync(batch.WrittenMemory, writing.Token).ConfigureAwait(false);
    }

    private static async ValueTask FlushBatchAndCancelAsync(Stream stream, ReplyBatch batch, CancellationTokenSource deadline, CancellationToken cancellationToken)
    {
        try
        {
            await FlushBatchAsync(stream, batch, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            try
            {
                await deadline.CancelAsync().ConfigureAwait(false);
            }
            catch (AggregateException error)
            {
                // Keep the write failure as the session's error if a cancellation callback fails.
                _ = error.InnerExceptions;
            }

            throw;
        }
    }

    private void AppendReply(ReplyBatch batch, in Response response)
    {
        // Inspect one framed reply at public ingress, including forwarded responses. Never scan bulk values.
        var start = batch.WrittenCount;
        response.AppendTo(batch, _resp3);
        _routes?.ObserveRespReply(batch.WrittenMemory.Span[start..]);
    }

    private async ValueTask WriteAsync(Stream stream, Response response, CancellationToken cancellationToken)
    {
        using var batch = new ReplyBatch();
        AppendReply(batch, in response);
        await FlushBatchAsync(stream, batch, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask WriteReadyResponsesAsync(Stream stream, Response first, CancellationTokenSource reading, CancellationToken abort)
    {
        using var batch = new ReplyBatch(in first, Request.HasFollowingBytes);
        var response = first;
        var count = 0;
        while (true)
        {
            AppendReply(batch, in response);
            count++;
            if (count == ReplyBatch.ReplyLimit || batch.WrittenCount >= ReplyBatch.FlushThreshold || ReadingStopped(reading))
                break;

            var status = Request.ReadBuffered(stream);
            if (status == ParseStatus.NeedMoreData)
                break;
            if (status == ParseStatus.Invalid)
            {
                RequestClose();
                AppendReply(batch, in ProtocolError);
                break;
            }

            var operation = CacheCommands.Identify(Request);
            if (CanExecuteLocally(operation, abort))
            {
                response = ExecuteCommand();
                continue;
            }

            response = await ExecuteBufferedAsync(operation, stream, batch, abort).ConfigureAwait(false);
            if (batch.WrittenCount == 0)
                count = 0;
        }

        await FlushBatchAsync(stream, batch, abort).ConfigureAwait(false);
    }

    private async ValueTask<Response> ExecuteBufferedAsync(BinaryOperation operation, Stream stream, ReplyBatch batch, CancellationToken abort)
    {
        using var deadline = SessionDeadline.Start(ref _commands, _connectionAbort, abort);
        var pending = ExecuteWithDeadlineAsync(operation, deadline, abort);
        if (pending.IsCompletedSuccessfully)
            return await pending.ConfigureAwait(false);

        var command = pending.AsTask();
        await Task.WhenAll(FlushBatchAndCancelAsync(stream, batch, deadline, abort).AsTask(), command).ConfigureAwait(false);
        batch.Clear();
        return await command.ConfigureAwait(false);
    }

    private async ValueTask<Response?> AuthenticateAsync(ReadOnlyMemory<byte> token, CancellationToken cancellationToken)
    {
        if (_validator == null)
            return AuthDisabled;
        if (token.Length is 0 or > ConnectionAuthenticationProtocol.MaximumTokenBytes || !Ascii.IsValid(token.Span))
            return Response.WrongPass;
        if (!_validator.TryEnter())
            return Response.Busy;

        try
        {
            var credential = Encoding.ASCII.GetString(token.Span);
            var identity = await _validator.ValidateAsync(credential, null, RequestClose, cancellationToken).ConfigureAwait(false);
            if (identity == null)
                return Response.WrongPass;
            if (_expiry != null)
            {
                await _expiry.DisposeAsync().ConfigureAwait(false);
                _expiry = null;
            }

            // Disposing a due timer can suppress its callback before it requests closure.
            if (_identity is { } previous && !_validator.IsWithinLifetime(previous))
                RequestClose();
            if (Volatile.Read(ref _closeRequested) != 0)
                return Response.NoAuth;

            cancellationToken.ThrowIfCancellationRequested();
            _identity = identity;
            _credential = credential;
            _expiry = _validator.CreateExpiryTimer(identity);
            return null;
        }
        finally
        {
            _validator.Exit();
        }
    }

    private async ValueTask<Response> ExecuteAsync(BinaryOperation operation, CancellationToken cancellationToken)
    {
        if (operation != BinaryOperation.Unspecified)
            return await _cache.ExecuteAsync(operation, Request, _connectionId, _identity, cancellationToken, _credential).ConfigureAwait(false);
        if (Request.IsCommand(0, "AUTH"u8))
            return await ExecuteAuthAsync(cancellationToken).ConfigureAwait(false);
        if (Request.IsCommand(0, "HELLO"u8))
            return await ExecuteHelloAsync(cancellationToken).ConfigureAwait(false);

        var authenticated = await IsAuthenticatedAsync(cancellationToken).ConfigureAwait(false);
        return authenticated ? ExecuteCommand() : Response.NoAuth;
    }

    private async ValueTask<Response> ExecuteAuthAsync(CancellationToken cancellationToken) => Request.Count switch
    {
        2 => await AuthenticateAsync(Request[1], cancellationToken).ConfigureAwait(false) ?? Response.Ok,
        3 => Request[1].Span.SequenceEqual("default"u8) ? await AuthenticateAsync(Request[2], cancellationToken).ConfigureAwait(false) ?? Response.Ok : Response.WrongPass,
        _ => Response.Arity,
    };

    private Response ExecuteCommand()
    {
        if (_metadata.IsDynamic && Request.IsCommand(0, "ASKING"u8))
        {
            _routes?.RespAskingRequests?.Add(1);
            return Metadata.NoSlots;
        }

        return Request.Count switch
        {
            1 when Request.IsCommand(0, "PING"u8) => Pong,
            2 when Request.IsCommand(0, "PING"u8) || Request.IsCommand(0, "ECHO"u8) => Response.Bulk(Request[1]),
            _ when Request.IsCommand(0, "PING"u8) || Request.IsCommand(0, "ECHO"u8) => Response.Arity,
            2 when Request.IsCommand(0, "SELECT"u8) => Request[1].Span.SequenceEqual("0"u8) ? Response.Ok : UnsupportedDatabase,
            _ when Request.IsCommand(0, "SELECT"u8) => Response.Arity,
            _ when _metadata.IsDynamic && Request.IsCommand(0, "CLUSTER"u8) => Metadata.NoSlots,
            _ when Request.IsCommand(0, "CLUSTER"u8) => Metadata.Cluster(Request),
            _ when Request.IsCommand(0, "INFO"u8) => _metadata.Info(Request),
            _ when Request.IsCommand(0, "CLIENT"u8) => _metadata.Client(Request),
            _ => Response.Unknown,
        };
    }

    private async ValueTask<Response> ExecuteHelloAsync(CancellationToken cancellationToken)
    {
        if (Request.Count == 1)
            return await IsAuthenticatedAsync(cancellationToken).ConfigureAwait(false) ? _metadata.Hello(_resp3) : Response.NoAuth;

        if (!HelloOptions.TryGetProtocol(Request, out var resp3))
            return UnsupportedProtocol;
        if (!TryGetHelloOptions(out var hello))
            return Response.Syntax;

        if (hello.HasPassword)
        {
            if (!Request[hello.PasswordIndex - 1].Span.SequenceEqual("default"u8))
                return Response.WrongPass;
            var auth = await AuthenticateAsync(Request[hello.PasswordIndex], cancellationToken).ConfigureAwait(false);
            if (auth is { } failure)
                return failure;
        }
        else if (!await IsAuthenticatedAsync(cancellationToken).ConfigureAwait(false))
        {
            return Response.NoAuth;
        }

        if (hello.HasName)
            _metadata.Name = Request[hello.NameIndex].ToArray();
        _resp3 = resp3;
        return _metadata.Hello(_resp3);
    }

    private ValueTask<bool> IsAuthenticatedAsync(CancellationToken cancellationToken) =>
        _validator != null && _identity != null ? _validator.IsCurrentAsync(_identity, cancellationToken) : ValueTask.FromResult(_validator == null);

    private ValueTask<Response> ExecuteFirstAsync(ParseStatus status, CancellationTokenSource reading, CancellationToken commandToken)
    {
        if (status == ParseStatus.Invalid)
        {
            RequestClose();
            return ValueTask.FromResult(ProtocolError);
        }

        reading.CancelAfter(Timeout.InfiniteTimeSpan);
        var operation = CacheCommands.Identify(Request);
        return CanExecuteLocally(operation, commandToken)
            ? ValueTask.FromResult(ExecuteCommand())
            : ExecuteFirstAsync(operation, commandToken);
    }

    private async ValueTask<Response> ExecuteFirstAsync(BinaryOperation operation, CancellationToken commandToken)
    {
        using var deadline = SessionDeadline.Start(ref _commands, _connectionAbort, commandToken);
        return await ExecuteWithDeadlineAsync(operation, deadline, commandToken).ConfigureAwait(false);
    }

    private bool CanExecuteLocally(BinaryOperation operation, CancellationToken commandToken)
    {
        commandToken.ThrowIfCancellationRequested();
        return operation == BinaryOperation.Unspecified && _validator == null && !Request.IsCommand(0, "AUTH"u8) && !Request.IsCommand(0, "HELLO"u8);
    }

    private async ValueTask<Response> ExecuteWithDeadlineAsync(BinaryOperation operation, CancellationTokenSource deadline, CancellationToken commandToken)
    {
        try
        {
            return await ExecuteAsync(operation, deadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !commandToken.IsCancellationRequested)
        {
            return DeadlineExceeded;
        }
    }

    private bool ReadingStopped(CancellationTokenSource reading) => Volatile.Read(ref _closeRequested) != 0 || reading.IsCancellationRequested;

    private void RequestClose()
    {
        if (Interlocked.Exchange(ref _closeRequested, 1) == 0)
            _stopReading?.CancelAfter(TimeSpan.Zero);
    }

    private bool TryGetHelloOptions(out HelloOptions hello)
    {
        var password = 0;
        var name = 0;
        for (var index = 2; index < Request.Count;)
        {
            if (password == 0 && index + 2 < Request.Count && Request.IsCommand(index, "AUTH"u8))
            {
                index += 2;
                password = index;
            }
            else if (name == 0 && index + 1 < Request.Count && Request.IsCommand(index, "SETNAME"u8) && Metadata.IsValidName(Request[index + 1].Span))
            {
                index++;
                name = index;
            }
            else
            {
                hello = default;
                return false;
            }

            index++;
        }

        hello = new HelloOptions(password, name);
        return true;
    }

    [Immutable]
    [StructLayout(LayoutKind.Auto)]
    private readonly record struct HelloOptions(int PasswordIndex, int NameIndex)
    {
        internal bool HasPassword => PasswordIndex != 0;

        internal bool HasName => NameIndex != 0;

        internal static bool TryGetProtocol(RequestReader request, out bool resp3)
        {
            resp3 = request[1].Span.SequenceEqual("3"u8);
            return resp3 || request[1].Span.SequenceEqual("2"u8);
        }
    }
}
