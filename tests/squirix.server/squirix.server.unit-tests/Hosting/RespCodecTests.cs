using System;
using System.Buffers;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Networking.Resp;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Verifies the RESP wire limits and preserves byte-level data through the codec.</summary>
public sealed class RespCodecTests
{
    /// <summary>One-byte reads preserve binary payloads and frame boundaries.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadsFragmentedBinaryRequests(CancellationToken cancellationToken)
    {
        byte[] payload = [0, 255, 13, 10];
        byte[] wire = [.. "*2\r\n$4\r\nECHO\r\n$4\r\n"u8, .. payload, .. "\r\n*1\r\n$4\r\nPING\r\n"u8];
        await using var stream = new FragmentedStream(wire);
        using var reader = new RequestReader();

        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader.Count).IsEqualTo(2);
        _ = await Assert.That(reader[0].Span.SequenceEqual("ECHO"u8)).IsTrue();
        _ = await Assert.That(reader[1].Span.SequenceEqual(payload)).IsTrue();

        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader.Count).IsEqualTo(1);
        _ = await Assert.That(reader[0].Span.SequenceEqual("PING"u8)).IsTrue();
        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.EndOfStream);
    }

    /// <summary>One read can contain multiple complete requests, including an empty bulk argument.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadsCoalescedFramesInOrder(CancellationToken cancellationToken)
    {
        await using var stream = new MemoryStream([.. "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n*1\r\n$4\r\nPING\r\n"u8]);
        using var reader = new RequestReader();

        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader.Count).IsEqualTo(2);
        _ = await Assert.That(reader[1].IsEmpty).IsTrue();
        _ = await Assert.That(stream.Position).IsEqualTo(stream.Length);
        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader[0].Span.SequenceEqual("PING"u8)).IsTrue();
        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.EndOfStream);
    }

    /// <summary>A busy connection can consume a whole pipeline without losing the partially read next frame.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BuffersLargePipelinesInOrder(CancellationToken cancellationToken)
    {
        await using var stream = new MemoryStream();
        var payload = new byte[1024];
        for (var i = 0; i < 128; i++)
        {
            payload[0] = Convert.ToByte(i);
            stream.Write("*2\r\n$4\r\nECHO\r\n$1024\r\n"u8);
            await stream.WriteAsync(payload, cancellationToken);
            stream.Write("\r\n"u8);
        }

        stream.Position = 0;
        using var reader = new RequestReader();
        var largestBatch = 0;
        var received = 0;
        while (await reader.ReadAsync(stream, cancellationToken) == ParseStatus.Done)
        {
            var count = 0;
            do
            {
                _ = await Assert.That(reader[1].Span[0]).IsEqualTo(Convert.ToByte(received++));
                count++;
            }
            while (reader.ReadBuffered(stream) == ParseStatus.Done);

            largestBatch = Math.Max(largestBatch, count);
        }

        _ = await Assert.That(received).IsEqualTo(128);
        _ = await Assert.That(largestBatch).IsGreaterThanOrEqualTo(16);
    }

    /// <summary>Checks the retained receive window on subsequent small requests after a burst.</summary>
    /// <param name="payloadSize">Bytes in the initial request argument.</param>
    /// <param name="expectedWindow">Expected read size after draining that request.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(8, 4096)]
    [Arguments(65522, 65536)]
    [Arguments(70000, 4096)]
    public async Task RetainsOnlyBoundedReadAhead(int payloadSize, int expectedWindow, CancellationToken cancellationToken)
    {
        using var reader = new RequestReader();
        var header = System.Text.Encoding.ASCII.GetBytes(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"*1\r\n${payloadSize}\r\n"));
        await using var burst = new MemoryStream([.. header, .. new byte[payloadSize], .. "\r\n"u8]);
        _ = await Assert.That(await reader.ReadAsync(burst, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader[0].Length).IsEqualTo(payloadSize);

        for (var i = 0; i < 2; i++)
        {
            await using var ping = new ReadWindowStream();
            _ = await Assert.That(await reader.ReadAsync(ping, cancellationToken)).IsEqualTo(ParseStatus.Done);
            _ = await Assert.That(ping.Window).IsEqualTo(expectedWindow);
            _ = await Assert.That(reader.IsCommand(0, "PING"u8)).IsTrue();
        }
    }

    /// <summary>Restores the previous read size after an oversized request and its buffered successor.</summary>
    /// <param name="workingBytes">Receive window before and after the oversized command.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(4096)]
    [Arguments(65536)]
    public async Task RestoresWindowAfterOversizedCommand(int workingBytes, CancellationToken cancellationToken)
    {
        using var reader = new RequestReader();
        if (workingBytes == 65536)
        {
            await using var warmup = new MemoryStream([.. "*1\r\n$65521\r\n"u8, .. new byte[65521], .. "\r\n"u8]);
            _ = await Assert.That(await reader.ReadAsync(warmup, cancellationToken)).IsEqualTo(ParseStatus.Done);
        }

        await using var before = new ReadWindowStream();
        _ = await Assert.That(await reader.ReadAsync(before, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(before.Window).IsEqualTo(workingBytes);

        await using var burst = new MemoryStream([.. "*1\r\n$70000\r\n"u8, .. new byte[70000], .. "\r\n*1\r\n$4\r\nPING\r\n"u8]);
        _ = await Assert.That(await reader.ReadAsync(burst, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader[0].Length).IsEqualTo(70000);
        _ = await Assert.That(reader.ReadBuffered(burst)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(reader.IsCommand(0, "PING"u8)).IsTrue();
        _ = await Assert.That(reader.ReadBuffered(burst)).IsEqualTo(ParseStatus.NeedMoreData);

        await using var after = new ReadWindowStream();
        _ = await Assert.That(await reader.ReadAsync(after, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(after.Window).IsEqualTo(workingBytes);
    }

    /// <summary>Repeated large frames skip intermediate windows and restore the previous receive buffer.</summary>
    /// <param name="warm">Whether to first grow the working window to 64 KiB.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReusesWindowAcrossLargeFrames(bool warm, CancellationToken cancellationToken)
    {
        using var reader = new RequestReader();
        if (warm)
        {
            await using var first = new MemoryStream([.. "*2\r\n$4\r\nECHO\r\n$65512\r\n"u8, .. new byte[65512], .. "\r\n"u8]);
            _ = await Assert.That(await reader.ReadAsync(first, cancellationToken)).IsEqualTo(ParseStatus.Done);
        }

        await using var stream = new LargeFrameStream();
        for (var i = 0; i < 4; i++)
        {
            stream.Position = 0;
            stream.GetBuffer()[65534] = byte.CreateChecked(i);
            _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Done);
            _ = await Assert.That(reader[1].Length).IsEqualTo(65513);
            _ = await Assert.That(reader[1].Span[^1]).IsEqualTo(byte.CreateChecked(i));
            _ = await Assert.That(stream.Reads).IsEqualTo((i + 1) * 2);
            _ = await Assert.That(stream.Window.Length).IsEqualTo(warm ? 65536 : 4096);
            _ = await Assert.That(stream.Reused).IsTrue();
        }
    }

    /// <summary>Closes the input on invalid or oversized framing before consuming the declared payload.</summary>
    /// <param name="wire">Malformed request bytes as ASCII.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments("*9\r\n")]
    [Arguments("*1\r\n$1048577\r\n")]
    [Arguments("*2\r\n$-1\r\n")]
    [Arguments("*1\r\n$1\r\nx!!")]
    [Arguments("*1\r\n$5\r\nx")]
    [Arguments("*00000001\r\n")]
    [Arguments("*0\r\n")]
    [Arguments("PING\r\n")]
    public async Task RejectsInvalidFraming(string wire, CancellationToken cancellationToken)
    {
        await using var stream = new MemoryStream(System.Text.Encoding.ASCII.GetBytes(wire));
        using var reader = new RequestReader();

        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Invalid);
    }

    /// <summary>Accepts the maximum bulk length and rejects a frame whose later valid bulk would exceed the total limit.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EnforcesFrameLimitAcrossArguments(CancellationToken cancellationToken)
    {
        await using var stream = new MemoryStream();
        stream.Write("*2\r\n$1048576\r\n"u8);
        stream.SetLength(stream.Length + RequestReader.MaxBulkBytes);
        stream.Position = stream.Length;
        stream.Write("\r\n$16384\r\n"u8);
        stream.Position = 0;
        using var reader = new RequestReader();

        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Invalid);
    }

    /// <summary>Writes version-specific nulls, an integer and an opaque bulk value.</summary>
    [Test]
    public async Task WritesWireReplies()
    {
        using var buffer = new ReplyBatch();
        default(Response).AppendTo(buffer, false);
        default(Response).AppendTo(buffer, true);
        Response.Integer(long.MinValue).AppendTo(buffer, false);
        Response.Bulk(new byte[] { 0, 255 }).AppendTo(buffer, false);

        byte[] expected = [.. "$-1\r\n_\r\n:-9223372036854775808\r\n$2\r\n"u8, 0, 255, .. "\r\n"u8];
        _ = await Assert.That(buffer.WrittenMemory.Span.SequenceEqual(expected)).IsTrue();
    }

    /// <summary>Buffered replies keep their bytes when the read buffer changes and a later reply grows the batch.</summary>
    [Test]
    public async Task PreservesBulkReplyAcrossBatchGrowth()
    {
        var source = new byte[] { 0, 255, 13, 10 };
        var first = Response.Bulk(source);
        using var batch = new ReplyBatch(in first, true);
        first.AppendTo(batch, false);
        Array.Fill<byte>(source, 1);

        var later = new byte[8192];
        later[0] = 7;
        later[^1] = 11;
        Response.Bulk(later).AppendTo(batch, false);
        Response.Integer(2).AppendTo(batch, false);
        byte[] expected = [.. "$4\r\n"u8, 0, 255, 13, 10, .. "\r\n$8192\r\n"u8, .. later, .. "\r\n:2\r\n"u8];
        Array.Clear(later);

        _ = await Assert.That(batch.WrittenMemory.Span.SequenceEqual(expected)).IsTrue();
    }

    /// <summary>Closing with a large frame still buffered returns both rentals exactly once.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeReturnsBothReceiveBuffers(CancellationToken cancellationToken)
    {
        var pool = new ReceiveBufferPool();
        using var reader = new RequestReader(pool);
        await using var stream = new LargeFrameStream();
        stream.Position = 0;
        _ = await Assert.That(await reader.ReadAsync(stream, cancellationToken)).IsEqualTo(ParseStatus.Done);
        _ = await Assert.That(stream.Window.Length).IsEqualTo(4096);
        _ = await Assert.That(pool.Rentals).IsEqualTo(2);
        _ = await Assert.That(pool.Returns).IsEqualTo(0);

        reader.Dispose();
        reader.Dispose();

        _ = await Assert.That(pool.Returns).IsEqualTo(2);
        _ = await Assert.That(pool.Cleared).IsTrue();
    }

    private sealed class ReadWindowStream : MemoryStream
    {
        internal ReadWindowStream()
            : base(System.Text.Encoding.ASCII.GetBytes("*1\r\n$4\r\nPING\r\n"))
        {
        }

        internal int Window { get; private set; }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Window = buffer.Length;
            return base.ReadAsync(buffer, cancellationToken);
        }
    }

    private sealed class ReceiveBufferPool : ArrayPool<byte>
    {
        internal int Rentals { get; private set; }
        internal int Returns { get; private set; }
        internal bool Cleared { get; private set; } = true;

        public override byte[] Rent(int minimumLength)
        {
            Rentals++;
            return new byte[minimumLength + 64];
        }

        public override void Return(byte[] array, bool clearArray = false)
        {
            ArgumentNullException.ThrowIfNull(array);
            Returns++;
            Cleared &= clearArray;
        }
    }

    private sealed class LargeFrameStream : MemoryStream
    {
        internal LargeFrameStream()
        {
            Write("*2\r\n$4\r\nECHO\r\n$65513\r\n"u8);
            SetLength(65535);
            Position = Length;
            Write("\r\n"u8);
        }

        internal int Reads { get; private set; }

        internal Memory<byte> Window { get; private set; }

        internal bool Reused { get; private set; } = true;

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (Position == 0)
            {
                if (Reads == 0)
                    Window = buffer;
                else
                    Reused &= Window.Equals(buffer);
            }

            Reads++;
            return base.ReadAsync(buffer, cancellationToken);
        }
    }

    private sealed class FragmentedStream : MemoryStream
    {
        internal FragmentedStream(byte[] bytes)
            : base(bytes)
        {
        }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            base.ReadAsync(buffer[..1], cancellationToken);
    }
}
