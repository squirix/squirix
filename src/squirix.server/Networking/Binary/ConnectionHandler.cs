using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.Networking.Binary;

/// <summary>Dispatches bounded concurrent requests and flushes ready responses from one writer.</summary>
internal sealed class ConnectionHandler
{
    /// <summary>Stable category used by existing operator log filters.</summary>
    internal const string LogCategory = "Squirix.Server.Adapters.Endpoint.BinaryConnectionPump";

    private const int DispatchBatchLimit = 4;

    private const int InlineRequestBytes = 4 * 1024;

    private const int MaxPending = 16;
    private const int ReadyBatchLimit = 8;
    private readonly Action _abort;
    private readonly CancellationToken _connectionClosed;
    private readonly LargeCacheRequests? _largeRequests;
    private readonly IServerLogger _log;
    private readonly Func<RequestFrame, ReadOnlyMemory<byte>, TimeSpan, Task, ValueTask<BinaryResponse>> _process;
    private readonly TimeProvider _timeProvider;

    private readonly IDuplexPipe _transport;
    private SessionWrite.Link? _previousSubmission;
    private Task _previousOrdered = Task.CompletedTask;

    /// <summary>Reader-owned slot until dispatch or rejection, including across partial body reads.</summary>
    private int _inputSlot = -1;

    private MultiplexedQueues? _queues;

    private ResponseBatch _ready;

    internal ConnectionHandler(
        IDuplexPipe transport,
        Action abort,
        Func<RequestFrame, ReadOnlyMemory<byte>, TimeSpan, Task, ValueTask<BinaryResponse>> process,
        IServerLogger log,
        TimeProvider timeProvider,
        CancellationToken connectionClosed,
        LargeCacheRequests? largeRequests = null)
    {
        _transport = transport;
        _connectionClosed = connectionClosed;
        _abort = abort;
        _log = log;
        _timeProvider = timeProvider;
        _process = process;
        _largeRequests = largeRequests;
    }

#if SQUIRIX_RPC_TRACE
    internal int TracePort { get; set; }
#endif

    internal bool PipelineWrites { private get; init; }

    internal int OccupiedSlots => _queues == null ? 0 : MaxPending - Queues.Slots.Reader.Count;

    /// <summary>Gets the queues initialized by the reader before it starts concurrent dispatch.</summary>
    private MultiplexedQueues Queues => _queues!;

    internal async Task RunAsync(CancellationToken readStop)
    {
        using var flush = new ConnectionFlush(_timeProvider, _connectionClosed);
        await RunDuplexAsync(flush, readStop).ConfigureAwait(false);
    }

    private async Task CompleteAsync(Task writer)
    {
        try
        {
#pragma warning disable VSTHRD003 // The connection tasks use ConfigureAwait(false) and unblock on peer disconnect.
            await Task.WhenAll(Queues.Jobs).ConfigureAwait(false);
        }
        finally
        {
            _ = Queues.Outgoing.Writer.TryComplete();
            try
            {
                await writer.ConfigureAwait(false);
            }
            finally
            {
                while (Queues.Outgoing.Reader.TryRead(out var pending))
                    pending.Discard(Queues);
            }
#pragma warning restore VSTHRD003
        }
    }

    private PartialFrame? ConsumeBuffered(PipeReader input, ReadResult result, CancellationToken stop, out bool waitingForSlot)
    {
        waitingForSlot = false;
        var buffer = result.Buffer;
        var (page, pageOffset) = ReadPage.Find(in buffer);
        var consumed = buffer.Start;
        var examined = consumed;
        QueuedCall[]? queued = null;
        var queuedCount = 0;
        try
        {
            if (result.IsCanceled || stop.IsCancellationRequested)
            {
                examined = buffer.End;
                stop.ThrowIfCancellationRequested();
                throw new OperationCanceledException("The binary input pipe canceled a read.");
            }

            while (buffer.Length >= Frames.RequestBytes && !stop.IsCancellationRequested)
            {
                if (!Queues.Slots.Reader.TryRead(out var slot))
                {
                    waitingForSlot = true;
                    return null;
                }

                _inputSlot = slot;
                var header = buffer;
                buffer = buffer.Slice(Frames.RequestBytes);
                consumed = examined = buffer.Start;
                var frame = FrameIo.ReadHeader(in header);
                if (frame.Size == Frames.ExtendedSize || buffer.Length < frame.Size)
                    return new PartialFrame(slot, frame);

                var body = FrameBody.Read(in buffer, frame.Size, page, pageOffset + Frames.RequestBytes);
                pageOffset += Frames.RequestBytes + frame.Size;
                buffer = buffer.Slice(frame.Size);
                consumed = examined = buffer.Start;
                if (stop.IsCancellationRequested)
                {
                    body.DiscardUndispatched();
                    break;
                }

                Dispatch(slot, in frame, in body, ref queued, ref queuedCount);
            }

            examined = buffer.End;
            stop.ThrowIfCancellationRequested();

            waitingForSlot = WaitForSlotOnEof(result, buffer.Length);
            return null;
        }
        finally
        {
            input.AdvanceTo(consumed, examined);
            QueueExecution(ref queued, ref queuedCount);
        }
    }

    /// <summary>Only the reader issues tickets. A barrier makes the next submission wait for full execution.</summary>
    /// <param name="frame">The next complete request on this connection.</param>
    private RequestFrame Issue(in RequestFrame frame)
    {
        if (!PipelineWrites)
            return frame;
        if (Unsafe.BitCast<int, BinaryOperation>(Frames.ReadOperationId(frame.Control)) is not (BinaryOperation.SetEntry or BinaryOperation.SetDistributed or BinaryOperation.TryAddEntry))
        {
            _previousSubmission = null;
            return frame;
        }

        var write = new SessionWrite(_previousSubmission?.Task ?? _previousOrdered, frame.Size, _previousSubmission);
        _previousSubmission = write.Submitted;
        return frame with { Write = write };
    }

    private void Dispatch(int slot, in RequestFrame input, in FrameBody body, ref QueuedCall[]? batch, ref int count)
    {
        _inputSlot = -1;
        var followsWrite = _previousSubmission != null;
        var frame = Issue(in input);
        var predecessor = _previousOrdered;
        TaskCompletionSource? completion = null;
        if (frame.RequiresMutationOrder || followsWrite)
        {
            if (frame.Size <= InlineRequestBytes && predecessor.IsCompletedSuccessfully)
            {
                QueueExecution(ref batch, ref count);
                DispatchInline(new QueuedCall(slot, frame, body, _timeProvider.GetTimestamp(), predecessor, null));
                return;
            }

            completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _previousOrdered = completion.Task;
        }

        body.Page?.Retain();
        batch ??= ArrayPool<QueuedCall>.Shared.Rent(DispatchBatchLimit);
        batch[count++] = new QueuedCall(slot, frame, body, _timeProvider.GetTimestamp(), predecessor, completion);
        if (count == DispatchBatchLimit)
            QueueExecution(ref batch, ref count);
    }

    private void DispatchInline(in QueuedCall call)
    {
        var submitted = Submit(in call, call.Body.Page != null);
        var pending = CompleteCallAsync(call, submitted);
        if (pending.IsCompletedSuccessfully)
        {
            Queues.Jobs[call.Slot] = Task.CompletedTask;
#pragma warning disable MA0045 // Completion was checked before taking the synchronous result.
            if (pending.Result is { } response)
#pragma warning restore MA0045
                Stage(in response, ref _ready);
            else
                Queues.ReturnSlot(call.Slot);
        }
        else
        {
            PublishReady();
            _previousOrdered = Queues.Jobs[call.Slot] = PublishOnCompletionAsync(call.Slot, pending);
        }
    }

    private Submission Submit(in QueuedCall call, bool borrowed = false)
    {
        // Protocol processing starts here. Admission and execution can still be pending.
        if (_connectionClosed.IsCancellationRequested)
            return new Submission(null, borrowed);

        ValueTask<BinaryResponse> completion;
        try
        {
            var elapsed = _timeProvider.GetElapsedTime(call.Received);
            completion = _process(call.Frame, call.Body.Bytes.AsMemory(call.Body.Offset, call.Frame.Size), elapsed, call.Predecessor);
        }
        catch (Exception error)
        {
            completion = ValueTask.FromException<BinaryResponse>(error);
        }

        // The reader may advance as soon as we hand an incomplete operation to its consumer.
        if (borrowed && !completion.IsCompleted)
        {
            call.Body.Page!.Retain();
            borrowed = false;
        }

        return new Submission(completion, borrowed);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<PendingResponse?> CompleteCallAsync(QueuedCall call, Submission submitted)
    {
        try
        {
            if (submitted.Completion is not { } completion)
                return null;

            var response = await completion.ConfigureAwait(false);
            return new PendingResponse(call.Slot, call.Frame.Id, response);
        }
        catch (OperationCanceledException) when (_connectionClosed.IsCancellationRequested)
        {
            // The transport is closed; the reply has no receiver.
            return null;
        }
        catch (Exception error)
        {
            if (_log.IsEnabled(ServerLogLevel.Error))
                Events.CallFailure.Write(_log, ServerLogLevel.Error, error, ValueTuple.Create(call.Frame.Id));
            return new PendingResponse(call.Slot, call.Frame.Id, new BinaryResponse(FrameStatus.Unknown));
        }
        finally
        {
            if (call.Frame.ValueBytes != null)
                _largeRequests!.Release(call.Frame.Size);
            else if (!submitted.Borrowed)
                call.Body.Release();
            if (call.Frame.Write is { } write && !write.Submitted.Task.IsCompleted)
            {
                // Authentication, decoding or cancellation can reject a frame before submission.
                await write.Previous.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                write.Submitted.SetResult();
            }

            if (call.Completion is { } completion)
            {
                // A rejected or expired request still links its successor to older mutations.
                await call.Predecessor.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                completion.SetResult();
            }
        }
    }

    private async Task ExecuteQueuedAsync(QueuedCall[] batch, int count)
    {
        var ready = default(ResponseBatch);
        Task? firstPending = null;
        List<Task>? incomplete = null;
        try
        {
            for (var i = 0; i < count; i++)
            {
                var call = batch[i];
                var submitted = Submit(in call);
                var pending = CompleteCallAsync(call, submitted);
                if (!pending.IsCompletedSuccessfully)
                {
                    var job = PublishOnCompletionAsync(call.Slot, pending);
                    if (firstPending == null)
                        firstPending = job;
                    else
                        (incomplete ??= [firstPending]).Add(job);
                }
                else if (await pending.ConfigureAwait(false) is { } response)
                {
                    Stage(in response, ref ready);
                }
                else
                {
                    Queues.ReturnSlot(call.Slot);
                }
            }

            Publish(ref ready);
            if (incomplete != null)
                await Task.WhenAll(incomplete).ConfigureAwait(false);
            else if (firstPending != null)
                await firstPending.ConfigureAwait(false);
        }
        finally
        {
            ready.Discard(Queues);
            ArrayPool<QueuedCall>.Shared.Return(batch, true);
        }
    }

    private void HandOffPending(int slot, in RequestFrame frame, ValueTask<PendingResponse?> pending)
    {
        var job = Queues.Jobs[slot] = PublishOnCompletionAsync(slot, pending);
        if (frame.RequiresMutationOrder)
            _previousOrdered = job;
    }

    private void Publish(ref ResponseBatch ready)
    {
        if (ready.Count == 0)
            return;

        if (!Queues.Outgoing.Writer.TryWrite(ready))
            ready.Discard(Queues);
        ready = default;
    }

    private void PublishBeforeWait(bool completed)
    {
        if (!completed)
            PublishReady();
    }

    private async Task PublishOnCompletionAsync(int slot, ValueTask<PendingResponse?> pending)
    {
        if (await pending.ConfigureAwait(false) is not { } response || !Queues.Outgoing.Writer.TryWrite(new ResponseBatch(in response)))
            Queues.ReturnSlot(slot);
    }

    private void PublishReady() => Publish(ref _ready);

    private void QueueExecution(ref QueuedCall[]? queued, ref int queuedCount)
    {
        if (queued is not { } batch)
            return;

        var count = queuedCount;
        queued = null;
        queuedCount = 0;
        Span<int> slots = stackalloc int[DispatchBatchLimit];
        for (var i = 0; i < count; i++)
            slots[i] = batch[i].Slot;

        var job = Task.Factory.StartNew(
            static state => state is QueuedDispatch work
                ? work.Handler.ExecuteQueuedAsync(work.Batch, work.Count)
                : throw new InvalidOperationException("Missing queued binary dispatch."),
            new QueuedDispatch(this, batch, count),
            CancellationToken.None,
            TaskCreationOptions.DenyChildAttach,
            TaskScheduler.Default).Unwrap();
        for (var i = 0; i < count; i++)
            Queues.Jobs[slots[i]] = job;
    }

    private async Task ReadAsync(CancellationToken stop)
    {
        var input = _transport.Input;
        try
        {
            while (!stop.IsCancellationRequested)
            {
                var read = input.ReadAsync(stop);
                PublishBeforeWait(read.IsCompletedSuccessfully);
                var result = await read.ConfigureAwait(false);
                var partial = ConsumeBuffered(input, result, stop, out var waitingForSlot);
                if (waitingForSlot && !await WaitForSlotAsync(stop).ConfigureAwait(false))
                    return;
                if (partial is { } frame && !await FrameIo.ReadPartialAsync(this, input, frame, stop).ConfigureAwait(false))
                    return;
            }
        }
        catch (Exception error) when (error is IOException or InvalidDataException)
        {
            _abort();
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // Allow already accepted calls to complete during graceful shutdown.
        }
        finally
        {
            if (_inputSlot >= 0)
                Queues.ReturnSlot(_inputSlot);
            PublishReady();
        }
    }

    private async Task RunDuplexAsync(ConnectionFlush flush, CancellationToken readStop)
    {
        Task? writer = null;
        try
        {
            if (!await BufferedDispatch.RunAsync(this, flush, readStop).ConfigureAwait(false))
                return;
            _queues ??= new MultiplexedQueues(false);
            writer = ResponseWriter.RunAsync(this, flush);
            await ReadAsync(readStop).ConfigureAwait(false);
        }
        finally
        {
            if (_queues != null)
            {
                writer ??= ResponseWriter.RunAsync(this, flush);
                await CompleteAsync(writer).ConfigureAwait(false);
            }
        }
    }

    private void Stage(in PendingResponse response, ref ResponseBatch ready)
    {
        ready = ready.Append(in response);
        if (ready.Count == ReadyBatchLimit)
            Publish(ref ready);
    }

    private ValueTask<bool> WaitForSlotAsync(CancellationToken stop)
    {
        var slots = Queues.Slots.Reader.WaitToReadAsync(stop);
        PublishBeforeWait(slots.IsCompletedSuccessfully);
        return slots;
    }

    private bool WaitForSlotOnEof(ReadResult result, long remaining)
    {
        var reachedEof = result.IsCompleted && remaining == result.Buffer.Length;

        // Drain an already accepted call before closing a full connection at EOF.
        return reachedEof && Queues.Slots.Reader.TryPeek(out _) ? throw new EndOfStreamException() : reachedEof;
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct RequestFrame(int Id, int Size, int Control, int? ValueBytes = null)
    {
        /// <summary>Gets the exclusive buffer for an extended frame. Pages and pool rentals stay borrowed.</summary>
        internal byte[]? DedicatedBody { get; init; }

        internal SessionWrite? Write { get; init; }

        internal bool RequiresMutationOrder =>
            Unsafe.BitCast<int, BinaryOperation>(Frames.ReadOperationId(Control)) is not (BinaryOperation.GetDistributed or BinaryOperation.GetValue);
    }

    private readonly record struct FrameBody(byte[] Bytes, int Offset = 0, ReadPage? Page = null)
    {
        internal static FrameBody Read(in ReadOnlySequence<byte> input, int size, ReadPage? contiguousPage, int bodyOffset)
        {
            if (contiguousPage != null)
                return new FrameBody(contiguousPage.Bytes, bodyOffset, contiguousPage);

            var first = input.First;
            if (size <= first.Length && ReadPage.Find(first) is ({ } page, var offset))
                return new FrameBody(page.Bytes, offset, page);

            var bytes = ArrayPool<byte>.Shared.Rent(size);
            input.Slice(0, size).CopyTo(bytes);
            return new FrameBody(bytes);
        }

        internal void DiscardUndispatched()
        {
            // A page has no call reference until dispatch; only a copied body needs returning here.
            if (Page == null)
                ArrayPool<byte>.Shared.Return(Bytes);
        }

        internal void Release()
        {
            if (Page == null)
                ArrayPool<byte>.Shared.Return(Bytes);
            else
                Page.Release();
        }
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct PartialFrame(int Slot, RequestFrame Frame);

    private readonly record struct PendingResponse(int Slot, int Id, BinaryResponse Response);

    private readonly record struct QueuedCall(int Slot, RequestFrame Frame, FrameBody Body, long Received, Task Predecessor, TaskCompletionSource? Completion);

    private readonly record struct Submission(ValueTask<BinaryResponse>? Completion, bool Borrowed);

    [Mutable]
    private readonly record struct ResponseBatch(PendingResponse First, PendingResponse[]? Remaining, int Count)
    {
        internal ResponseBatch(in PendingResponse first)
            : this(first, null, 1)
        {
        }

        internal static bool TryRead(ChannelReader<ResponseBatch> reader, ref ResponseBatch current, ref int index, out PendingResponse response)
        {
            if (current.Count == 0 && !reader.TryRead(out current))
            {
                response = default;
                return false;
            }

            response = Take(ref current, index++);
            if (index != current.Count)
                return true;
            current.Release();
            current = default;
            index = 0;
            return true;
        }

        internal ResponseBatch Append(in PendingResponse response)
        {
            if (Count == 0)
                return new ResponseBatch(in response);

            var remaining = Remaining ?? ArrayPool<PendingResponse>.Shared.Rent(MaxPending - 1);
            remaining[Count - 1] = response;
            return new ResponseBatch(First, remaining, Count + 1);
        }

        internal void Discard(MultiplexedQueues queues, int index = 0)
        {
            for (; index < Count; index++)
                queues.ReturnSlot(index == 0 ? First.Slot : Remaining![index - 1].Slot);
            Release();
        }

        internal void Release()
        {
            if (Remaining != null)
                ArrayPool<PendingResponse>.Shared.Return(Remaining, true);
        }

        private static PendingResponse Take(ref ResponseBatch batch, int index)
        {
            if (index == 0)
            {
                var first = batch.First;
                batch = batch with { First = default };
                return first;
            }

            ref var entry = ref batch.Remaining![index - 1];
            var response = entry;
            entry = default;
            return response;
        }
    }

    private sealed record QueuedDispatch(ConnectionHandler Handler, QueuedCall[] Batch, int Count);

    /// <summary>Dispatches contiguous pages directly until an operation needs the multiplexed reader and writer.</summary>
    private static class BufferedDispatch
    {
        private const int MaxFrames = 128;

        internal static async Task<bool> RunAsync(ConnectionHandler handler, ConnectionFlush output, CancellationToken stop)
        {
            try
            {
                while (!stop.IsCancellationRequested)
                {
#if SQUIRIX_RPC_TRACE
                    var trace = AppContext.GetData("Squirix.RpcTrace") as Action<string, int, int, long>;
                    trace?.Invoke("reading", handler.TracePort, -1, 0);
#endif
                    var read = await handler._transport.Input.ReadAsync(stop).ConfigureAwait(false);
#if SQUIRIX_RPC_TRACE
                    trace?.Invoke("received", handler.TracePort, -1, read.Buffer.Length);
#endif
                    var (transfer, eof, bytes) = await ConsumeAsync(handler, read, stop).ConfigureAwait(false);
                    if (bytes != 0 && !await FlushAsync(handler, output).ConfigureAwait(false))
                        return false;
                    if (transfer || eof)
                        return transfer;
                }
            }
            catch (Exception error) when (error is IOException or InvalidDataException or OperationCanceledException)
            {
                if (!stop.IsCancellationRequested)
                    handler._abort();
            }

            return false;
        }

        private static async ValueTask<(bool Transfer, bool Eof, int Bytes)> ConsumeAsync(ConnectionHandler handler, ReadResult read, CancellationToken stop)
        {
            var buffer = read.Buffer;
            var consumed = 0;
            var bytes = 0;
            try
            {
                if (ShouldStop(read))
                    return (false, read.IsCanceled || read.IsCompleted, 0);
                if (ReadPage.Find(in buffer) is not ({ } page, var offset))
                    return (true, false, 0);

                var input = buffer.First;
                var output = Memory<byte>.Empty;
                for (var count = 0; count < MaxFrames && consumed < input.Length && !stop.IsCancellationRequested; count++)
                {
                    if (!TryRead(input.Span[consumed..], out var frame))
                        return (true, false, bytes);

                    var body = new FrameBody(page.Bytes, offset + consumed + Frames.RequestBytes, page);
                    consumed += Frames.RequestBytes + frame.Size;
                    frame = handler.Issue(in frame);
                    var call = new QueuedCall(0, frame, body, handler._timeProvider.GetTimestamp(), Task.CompletedTask, null);
                    var submitted = handler.Submit(in call, true);
                    var pending = handler.CompleteCallAsync(call, submitted);
                    if (!pending.IsCompletedSuccessfully)
                    {
                        handler._queues = new MultiplexedQueues(true);
                        handler.HandOffPending(0, in frame, pending);
                        return (true, false, bytes);
                    }

                    if (await pending.ConfigureAwait(false) is not { } reply)
                        break;
                    var written = EncodeOrTransfer(handler, in reply, ref output, bytes);
                    if (written < 0)
                        return (true, false, bytes);
                    bytes += written;
                }

                return (false, read.IsCompleted && consumed == input.Length, bytes);
            }
            finally
            {
                if (bytes != 0)
                    handler._transport.Output.Advance(bytes);
                var position = buffer.GetPosition(consumed);
                handler._transport.Input.AdvanceTo(position, position);
            }
        }

        private static int EncodeOrTransfer(ConnectionHandler handler, in PendingResponse reply, ref Memory<byte> output, int used)
        {
            if (output.IsEmpty)
                output = handler._transport.Output.GetMemory(Frames.MaxBatchBytes)[..Frames.MaxBatchBytes];
            var target = output.Span[used..];
            var payload = reply.Response.Payload;
            var size = payload?.CalculateSize() ?? 0;
            var length = Frames.ReplyBytes + size;
            if (length > target.Length)
            {
                handler._queues = new MultiplexedQueues(true);
                _ = handler._queues.Outgoing.Writer.TryWrite(new ResponseBatch(in reply));
                return -1;
            }

            var status = Unsafe.BitCast<FrameStatus, int>(reply.Response.Status);
            if (size == 0 || payload == null)
                Frames.WriteReply(target, reply.Id, 0, status);
            else
                Frames.WriteReplyMessage(target, reply.Id, size, status, payload);
            return length;
        }

        private static async ValueTask<bool> FlushAsync(ConnectionHandler handler, ConnectionFlush output)
        {
            var flush = await output.WriteAsync(handler._transport.Output).ConfigureAwait(false);
            if (flush is { IsCanceled: false, IsCompleted: false })
                return true;

            handler._abort();
            return false;
        }

        private static bool ShouldStop(ReadResult read) => read.IsCanceled || read.Buffer.IsEmpty;

        private static bool TryRead(ReadOnlySpan<byte> bytes, out RequestFrame frame)
        {
            frame = default;
            if (bytes.Length < Frames.RequestBytes)
                return false;
            frame = FrameIo.ReadHeader(bytes);
            return frame.Size <= InlineRequestBytes && bytes.Length >= Frames.RequestBytes + frame.Size;
        }
    }

    private static class Events
    {
        internal static readonly LogEvent CallFailure = new(3032, "LogCallFailure", "Binary cache request {RequestId} failed");
    }

    private static class FrameIo
    {
        internal static RequestFrame ReadHeader(in ReadOnlySequence<byte> buffer)
        {
            var first = buffer.FirstSpan;
            if (first.Length >= Frames.RequestBytes)
                return ReadHeader(first);

            Span<byte> header = stackalloc byte[Frames.RequestBytes];
            buffer.Slice(0, Frames.RequestBytes).CopyTo(header);
            return ReadHeader(header);
        }

        internal static RequestFrame ReadHeader(ReadOnlySpan<byte> header)
        {
            var (id, size, control) = Frames.ReadRequest(header);
            return new RequestFrame(id, size, control);
        }

        internal static async ValueTask<bool> ReadPartialAsync(ConnectionHandler handler, PipeReader input, PartialFrame partial, CancellationToken stop)
        {
            var stream = input.AsStream(true);
            await using var streamLifetime = stream.ConfigureAwait(false);
            byte[] body;
            var frame = partial.Frame;
            using (var deadline = new TimedCancellation(RpcAttemptTimeout.OperationDeadline, handler._timeProvider, stop))
            {
                try
                {
                    if (frame.Size == Frames.ExtendedSize)
                        return await ReadExtendedAsync(handler, stream, partial, deadline.Token).ConfigureAwait(false);

                    var read = ReadBodyAsync(stream, frame.Size, deadline.Token);
                    handler.PublishBeforeWait(read.IsCompletedSuccessfully);
                    body = await read.ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (deadline.IsCancellationRequested && !stop.IsCancellationRequested)
                {
                    // A timed-out body leaves the connection between frame boundaries.
                    handler._abort();
                    return false;
                }
            }

            QueuedCall[]? batch = null;
            var count = 0;
            handler.Dispatch(partial.Slot, partial.Frame, new FrameBody(body), ref batch, ref count);
            handler.QueueExecution(ref batch, ref count);
            return true;
        }

        private static async ValueTask<byte[]> ReadBodyAsync(Stream input, int size, CancellationToken cancellationToken)
        {
            var body = ArrayPool<byte>.Shared.Rent(size);
            try
            {
                await input.ReadExactlyAsync(body.AsMemory(0, size), cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                return body;
            }
            catch
            {
                ArrayPool<byte>.Shared.Return(body);
                throw;
            }
        }

        private static async ValueTask<bool> ReadExtendedAsync(ConnectionHandler handler, Stream stream, PartialFrame partial, CancellationToken cancellationToken)
        {
            if (handler._largeRequests is not { } admission)
                throw new InvalidDataException("Extended cache frames were not negotiated.");

            handler.PublishReady();
            var (size, valueBytes) = await ReadExtensionAsync(stream, cancellationToken).ConfigureAwait(false);
            if (admission.Admit(size, valueBytes) is { } refusal)
            {
                handler._inputSlot = -1;
                var response = new PendingResponse(partial.Slot, partial.Frame.Id, refusal);
                _ = handler.Queues.Outgoing.Writer.TryWrite(new ResponseBatch(in response));
                await SkipBodyAsync(stream, size, cancellationToken).ConfigureAwait(false);
                return true;
            }

            try
            {
                var body = GC.AllocateUninitializedArray<byte>(size);
                await stream.ReadExactlyAsync(body, cancellationToken).ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                QueuedCall[]? batch = null;
                var count = 0;
                handler.Dispatch(partial.Slot, partial.Frame with { Size = size, ValueBytes = valueBytes, DedicatedBody = body }, new FrameBody(body), ref batch, ref count);
                handler.QueueExecution(ref batch, ref count);
                return true;
            }
            catch
            {
                admission.Release(size);
                throw;
            }
        }

        private static async ValueTask<(int Size, int ValueBytes)> ReadExtensionAsync(Stream input, CancellationToken cancellationToken)
        {
            var bytes = ArrayPool<byte>.Shared.Rent(Frames.ExtendedRequestBytes);
            try
            {
                await input.ReadExactlyAsync(bytes.AsMemory(0, Frames.ExtendedRequestBytes), cancellationToken).ConfigureAwait(false);
                return (Frames.ReadExtendedSize(bytes), BinaryPrimitives.ReadInt32BigEndian(bytes.AsSpan(sizeof(int))));
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(bytes);
            }
        }

        private static async ValueTask SkipBodyAsync(Stream input, int size, CancellationToken cancellationToken)
        {
            var buffer = ArrayPool<byte>.Shared.Rent(Frames.MaxBatchBytes);
            try
            {
                while (size > 0)
                {
                    var length = Math.Min(size, Frames.MaxBatchBytes);
                    await input.ReadExactlyAsync(buffer.AsMemory(0, length), cancellationToken).ConfigureAwait(false);
                    size -= length;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
    }

    private static class ResponseWriter
    {
        internal static async Task RunAsync(ConnectionHandler connection, ConnectionFlush output)
        {
            var writer = connection._transport.Output;
            var stop = connection._connectionClosed;
            var current = default(ResponseBatch);
            var index = 0;
            try
            {
                while (index < current.Count || await connection.Queues.Outgoing.Reader.WaitToReadAsync(stop).ConfigureAwait(false))
                {
                    stop.ThrowIfCancellationRequested();
                    var size = WriteReady(connection, ref current, ref index, out var large);
                    if (size >= 0)
                    {
                        try
                        {
                            await WriteLargeAsync(connection, writer, large, size, stop).ConfigureAwait(false);
                        }
                        finally
                        {
                            connection.Queues.ReturnSlot(large.Slot);
                        }
                    }

                    var flush = await output.WriteAsync(writer).ConfigureAwait(false);
                    if (flush is { IsCanceled: false, IsCompleted: false })
                        continue;

                    connection._abort();
                    return;
                }
            }
            catch (Exception error) when (error is IOException or OperationCanceledException)
            {
                connection._abort();
            }
            finally
            {
                current.Discard(connection.Queues, index);
            }
        }

        private static void EncodeResponse(Span<byte> target, in PendingResponse frame, int size)
        {
            var status = frame.Response.Status;
            if (size > Frames.MaxResponseBytes)
            {
                size = 0;
                status = FrameStatus.ResourceExhausted;
            }

            if (size == 0 || frame.Response.Payload == null)
                Frames.WriteReply(target, frame.Id, 0, Unsafe.BitCast<FrameStatus, int>(status));
            else
                Frames.WriteReplyMessage(target, frame.Id, size, Unsafe.BitCast<FrameStatus, int>(status), frame.Response.Payload);
        }

        private static async ValueTask WriteExtendedResponseAsync(PipeWriter writer, PendingResponse frame, int size, CancellationToken cancellationToken)
        {
            using var segments = new WireSegments();
            const int headerBytes = Frames.ReplyBytes + Frames.ExtendedReplyBytes;
            var header = segments.GetMemory(headerBytes);
            Frames.WriteReply(header.Span, frame.Id, Frames.ExtendedSize, Unsafe.BitCast<FrameStatus, int>(frame.Response.Status));
            Frames.WriteExtendedSize(header.Span[Frames.ReplyBytes..], size);
            segments.Advance(headerBytes);
            frame.Response.Payload!.WriteTo(segments);
            foreach (var chunk in segments)
            {
                var flush = await writer.WriteAsync(chunk, cancellationToken).ConfigureAwait(false);
                if (flush.IsCanceled || flush.IsCompleted)
                    throw new IOException("Extended cache reply was interrupted.");
            }
        }

        private static async ValueTask WriteLargeAsync(ConnectionHandler connection, PipeWriter writer, PendingResponse frame, int size, CancellationToken stop)
        {
            if (connection._largeRequests != null && size is > Frames.MaxResponseBytes and <= Frames.MaxExtendedBodyBytes)
            {
                using var transfer = new TimedCancellation(RpcAttemptTimeout.OperationDeadline, connection._timeProvider, stop);
                await WriteExtendedResponseAsync(writer, frame, size, transfer.Token).ConfigureAwait(false);
                return;
            }

            var length = Frames.ReplyBytes + (size <= Frames.MaxResponseBytes ? size : 0);
            EncodeResponse(writer.GetSpan(length), in frame, size);
            writer.Advance(length);
        }

        private static int WriteReady(ConnectionHandler connection, ref ResponseBatch current, ref int index, out PendingResponse large)
        {
            InlineArray16<(PendingResponse Frame, int Size)> frames = default;
            var count = 0;
            var bytes = 0;
            var largeSize = -1;
            var encoded = 0;
            large = default;
            try
            {
                while (count < frames[..].Length && ResponseBatch.TryRead(connection.Queues.Outgoing.Reader, ref current, ref index, out var frame))
                {
                    // Keep ownership even if measuring or encoding a payload fails.
                    ref var entry = ref frames[count++];
                    entry.Frame = frame;
                    entry.Size = frame.Response.Payload?.CalculateSize() ?? 0;
                    if (entry.Size > Frames.MaxResponseBytes || entry.Size > (Frames.MaxBatch * Frames.MaxBatchBytes) - bytes - Frames.ReplyBytes)
                    {
                        large = frame;
                        largeSize = entry.Size;
                        break;
                    }

                    bytes += Frames.ReplyBytes + entry.Size;
                }

                if (bytes == 0)
                    return largeSize;
                var ready = largeSize < 0 ? count : count - 1;
                var writer = connection._transport.Output;
                var target = writer.GetSpan(bytes);
                for (; encoded < ready; encoded++)
                {
                    ref var item = ref frames[encoded];
                    EncodeResponse(target, in item.Frame, item.Size);
                    target = target[(Frames.ReplyBytes + item.Size)..];
                    connection.Queues.ReturnSlot(item.Frame.Slot);
                }

                writer.Advance(bytes);
                return largeSize;
            }
            catch
            {
                for (; encoded < count; encoded++)
                    connection.Queues.ReturnSlot(frames[encoded].Frame.Slot);
                throw;
            }
        }
    }

    private sealed class MultiplexedQueues
    {
        internal MultiplexedQueues(bool firstSlotInUse)
        {
            Array.Fill(Jobs, Task.CompletedTask);
            for (var slot = firstSlotInUse ? 1 : 0; slot < MaxPending; slot++)
                _ = Slots.Writer.TryWrite(slot);
        }

        internal Task[] Jobs { get; } = new Task[MaxPending];

        internal Channel<ResponseBatch> Outgoing { get; } = Channel.CreateBounded<ResponseBatch>(new BoundedChannelOptions(MaxPending) { SingleReader = true });

        internal Channel<int> Slots { get; } = Channel.CreateBounded<int>(MaxPending);

        internal void ReturnSlot(int slot) => _ = Slots.Writer.TryWrite(slot);
    }
}
