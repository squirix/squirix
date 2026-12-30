using System;
using System.IO;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Networking.Binary;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks writes to the underlying stream while the binary connection is multiplexing calls.</summary>
public sealed class BinaryResponseWriterTests
{
    /// <summary>A lone reply is sent immediately and accumulated replies share one stream write even across the default pipe segment size.</summary>
    /// <param name="payloadBytes">The size of an ordinary response value.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(32)]
    [Arguments(4096)]
    [Arguments(20000)]
    [Timeout(15_000)]
    public async Task WritesReadyRepliesWithoutWaiting(int payloadBytes, CancellationToken cancellationToken)
    {
        var input = new Pipe();
        await using var stream = new GatedStream();
        var output = new NativeBinaryEndpoint.StreamPipe(stream);
        var transport = new ConnectionPrefaceTransport.TransportPipe(input.Reader, output.Output);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new ConnectionHandler(
            transport,
            stop.Cancel,
            async (frame, _, _, _) =>
            {
                if (frame.Id != 9)
                    return Reply(frame.Id, payloadBytes);
                entered.SetResult();
                await release.Task.WaitAsync(stop.Token);
                return Reply(frame.Id, payloadBytes);
            },
            NullLogger.Instance,
            TimeProvider.System,
            stop.Token);
        var running = handler.RunAsync(stop.Token);
        try
        {
            Send(input.Writer, 0);
            _ = await input.Writer.FlushAsync(stop.Token);
            var single = await stream.Writes.Reader.ReadAsync(stop.Token);
            _ = await Assert.That(single.AsSpan().SequenceEqual(Expected(0, 0, payloadBytes))).IsTrue();

            _ = await Assert.That(stream.FirstBufferCapacity).IsGreaterThan(0);
            _ = await Assert.That(stream.FirstBufferCapacity).IsLessThan(128 * 1024);

            for (var id = 1; id <= 9; id++)
                Send(input.Writer, id);
            _ = await input.Writer.FlushAsync(stop.Token);
            await entered.Task.WaitAsync(stop.Token);
            _ = stream.Resume.TrySetResult();

            var ready = await stream.Writes.Reader.ReadAsync(stop.Token);
            _ = await Assert.That(ready.AsSpan().SequenceEqual(Expected(1, 8, payloadBytes))).IsTrue();
            release.SetResult();
            var large = await stream.Writes.Reader.ReadAsync(stop.Token);
            _ = await Assert.That(large.AsSpan().SequenceEqual(Expected(9, 9, payloadBytes))).IsTrue();
        }
        finally
        {
            _ = release.TrySetResult();
            _ = stream.Resume.TrySetResult();
            await stop.CancelAsync();
            await running;
            await input.Writer.CompleteAsync();
            await input.Reader.CompleteAsync();
            await output.Output.CompleteAsync();
            await output.Input.CompleteAsync();
        }
    }

    private static byte[] Expected(int first, int last, int payloadBytes)
    {
        using var bytes = new MemoryStream();
        Span<byte> header = stackalloc byte[Frames.ReplyBytes];
        for (var id = first; id <= last; id++)
        {
            var reply = Reply(id, payloadBytes);
            var body = reply.Payload?.ToByteArray() ?? [];
            Frames.WriteReply(header, id, body.Length, Unsafe.BitCast<FrameStatus, int>(reply.Status));
            bytes.Write(header);
            bytes.Write(body);
        }

        return bytes.ToArray();
    }

    private static BinaryResponse Reply(int id, int payloadBytes) => id switch
    {
        0 => new BinaryResponse(FrameStatus.Ok),
        5 => new BinaryResponse(FrameStatus.InvalidArgument),
        _ => new BinaryResponse(
            FrameStatus.Ok,
            new GetValueAsyncResponse { Found = true, Value = new CacheValue { StringValue = new string(Convert.ToChar('a' + id), id == 9 ? 20000 : payloadBytes + id) } }),
    };

    private static void Send(PipeWriter writer, int id)
    {
        Frames.WriteRequest(writer.GetSpan(Frames.RequestBytes), id, 0, (Unsafe.BitCast<BinaryOperation, int>(BinaryOperation.SetEntry) << 16) | 5000);
        writer.Advance(Frames.RequestBytes);
    }

    private sealed class GatedStream : MemoryStream
    {
        internal int FirstBufferCapacity { get; private set; }

        internal TaskCompletionSource Resume { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Channel<byte[]> Writes { get; } = Channel.CreateUnbounded<byte[]>();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (FirstBufferCapacity == 0 && MemoryMarshal.TryGetArray(buffer, out var segment))
                FirstBufferCapacity = segment.Array!.Length;
            await Writes.Writer.WriteAsync(buffer.ToArray(), cancellationToken);
            await Resume.Task.WaitAsync(cancellationToken);
        }
    }
}
