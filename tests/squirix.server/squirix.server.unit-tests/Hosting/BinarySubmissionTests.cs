using System;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Threading.Tasks.Sources;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Networking.Binary;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks ownership between submission and terminal completion.</summary>
public sealed class BinarySubmissionTests
{
    /// <summary>Disconnecting or failing the writer must drain the outstanding operation exactly once.</summary>
    /// <param name="writerFailure">Whether another reply encounters a closed output pipe.</param>
    /// <param name="cancel">Whether the pending operation observes the disconnect.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [NotInParallel]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task CloseDrainsSubmittedCall(bool writerFailure, bool cancel, CancellationToken cancellationToken)
    {
        await using var connection = new ConnectionPrefaceTransport.ProbeConnection(new PipeOptions(ReadPage.Pool));
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, connection.ConnectionClosed);
        stop.CancelAfter(TimeSpan.FromSeconds(10));
        var dispatcher = new PausedDispatcher();
        var handler = new ConnectionHandler(
            connection.Transport,
            connection.Abort,
            (frame, body, _, _) => dispatcher.SubmitAsync(frame.Id, body),
            NullLogger.Instance,
            TimeProvider.System,
            connection.ConnectionClosed);
        var input = connection.Incoming.Writer;
        var page = WriteFrame(input, 1);
        _ = await input.FlushAsync(stop.Token);
        var processing = handler.RunAsync(stop.Token);
        await dispatcher.Submitted.Task.WaitAsync(stop.Token);
        if (writerFailure)
        {
            await connection.Outgoing.Reader.CompleteAsync();
            _ = WriteFrame(input, 2);
            _ = await input.FlushAsync(cancellationToken);
        }
        else
        {
            connection.Abort();
        }

        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var registration = connection.ConnectionClosed.Register(static state => (state as TaskCompletionSource)!.TrySetResult(), closed);
        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        var pending = !processing.IsCompleted && dispatcher.Consumed == 0;
        dispatcher.Finish(cancel, connection.ConnectionClosed);
        await processing.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        await connection.Incoming.Reader.CompleteAsync();
        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(dispatcher.Consumed).IsEqualTo(1);
        _ = await Assert.That(dispatcher.Received).IsEqualTo(byte.CreateChecked(42));
        _ = await Assert.That(page.Bytes.Length).IsEqualTo(0);
        _ = await Assert.That(handler.OccupiedSlots).IsEqualTo(0);
    }

    /// <summary>An extended body reserves its budget until the consumer finishes or the read fails.</summary>
    /// <param name="truncated">Whether the stream ends during the body.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ExtendedBodyReturnsBudgetOnce(bool truncated, CancellationToken cancellationToken)
    {
        const int size = Frames.MaxRequestBytes + 1;
        const int prefix = Frames.RequestBytes + Frames.ExtendedRequestBytes;
        await using var connection = new ConnectionPrefaceTransport.ProbeConnection();
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        stop.CancelAfter(TimeSpan.FromSeconds(10));
        var budget = new LargeCacheRequests(false, size);
        var dispatcher = new PausedDispatcher();
        var handler = new ConnectionHandler(
            connection.Transport,
            connection.Abort,
            (frame, body, _, _) => dispatcher.SubmitAsync(frame.Id, body),
            NullLogger.Instance,
            TimeProvider.System,
            connection.ConnectionClosed,
            budget);
        var input = connection.Incoming.Writer;
        var header = input.GetMemory(prefix + 1);
        Frames.WriteRequest(header.Span, 1, Frames.ExtendedSize, (Unsafe.BitCast<BinaryOperation, int>(BinaryOperation.SetEntry) << 16) | 5000);
        Frames.WriteExtendedSize(header.Span[Frames.RequestBytes..], size);
        Frames.WriteExtendedSize(header.Span[(Frames.RequestBytes + sizeof(int))..], size);
        header.Span[prefix] = 42;
        input.Advance(prefix + 1);
        var processing = handler.RunAsync(stop.Token);
        _ = await input.FlushAsync(stop.Token);
        if (truncated)
        {
            await input.CompleteAsync();
        }
        else
        {
            _ = await input.WriteAsync(new byte[size - 1], stop.Token);
            await dispatcher.Submitted.Task.WaitAsync(stop.Token);
            var refused = budget.Admit(1, 1);
            await stop.CancelAsync();
            dispatcher.Finish(false, connection.ConnectionClosed);
            _ = await Assert.That(refused).IsNotNull();
        }

        await processing.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        _ = await Assert.That(connection.Aborted).IsEqualTo(truncated);
        _ = await Assert.That(dispatcher.Submitted.Task.IsCompleted).IsEqualTo(!truncated);
        _ = await Assert.That(dispatcher.Consumed).IsEqualTo(truncated ? 0 : 1);
        _ = await Assert.That(dispatcher.Received).IsEqualTo(byte.CreateChecked(truncated ? 0 : 42));
        _ = await Assert.That(handler.OccupiedSlots).IsEqualTo(0);
        _ = await Assert.That(budget.Admit(size, size)).IsNull();
        _ = await Assert.That(budget.Admit(1, 1)).IsNotNull();
        budget.Release(size);
    }

    private static ReadPage WriteFrame(PipeWriter writer, int id)
    {
        var memory = writer.GetMemory(Frames.RequestBytes + 1);
        var control = (Unsafe.BitCast<BinaryOperation, int>(BinaryOperation.GetValue) << 16) | 5000;
        Frames.WriteRequest(memory.Span, id, 1, control);
        memory.Span[Frames.RequestBytes] = 42;
        var (page, _) = ReadPage.Find(memory);
        writer.Advance(Frames.RequestBytes + 1);
        return page!;
    }

    private sealed class PausedDispatcher : IValueTaskSource<BinaryResponse>
    {
        private ReadOnlyMemory<byte> _body;
        private ManualResetValueTaskSourceCore<BinaryResponse> _source = new() { RunContinuationsAsynchronously = true };

        internal int Consumed { get; private set; }

        internal byte Received { get; private set; }

        internal TaskCompletionSource Submitted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public BinaryResponse GetResult(short token)
        {
            Consumed++;
            Received = _body.Span[0];
            return _source.GetResult(token);
        }

        public ValueTaskSourceStatus GetStatus(short token) => _source.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            _source.OnCompleted(continuation, state, token, flags);

        internal void Finish(bool cancel, CancellationToken token)
        {
            if (cancel)
                _source.SetException(new OperationCanceledException(token));
            else
                _source.SetResult(new BinaryResponse(FrameStatus.Ok));
        }

        internal ValueTask<BinaryResponse> SubmitAsync(int id, ReadOnlyMemory<byte> body)
        {
            if (id != 1)
                return ValueTask.FromResult(new BinaryResponse(FrameStatus.Ok));
            _body = body;
            Submitted.SetResult();
            return new ValueTask<BinaryResponse>(this, _source.Version);
        }
    }
}
