using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises the private, one-hop RESP forwarding contract.</summary>
public sealed class RespForwardFrameTests
{
    private static readonly ClusterDirectHint Route = new(Guid.NewGuid().ToString("N"), 3, 5, true)
    {
        Range = new NativeRangeStamp(Guid.NewGuid(), Guid.NewGuid(), 12, Guid.NewGuid(), ulong.MaxValue),
    };

    /// <summary>Checks that accepts only one complete reply.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task AcceptsOnlyOneCompleteReply()
    {
        foreach (var payload in new byte[][]
                 {
                     [.. "+OK\r\n"u8], [.. "-ERR unavailable\r\n"u8], [.. ":-2\r\n"u8], [.. "_\r\n"u8],
                     [.. "$-1\r\n"u8], [.. "$0\r\n\r\n"u8], [.. "$3\r\n"u8, 255, 13, 10, 13, 10],
                 })
        {
            var bytes = new RespForwardReply { Payload = payload }.ToByteArray();
            var copy = RespForwardReply.Parser.ParseFrom(bytes);
            _ = await Assert.That(copy.Payload.AsSpan().SequenceEqual(payload)).IsTrue();
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RespForwardFrame.Parser.ParseFrom(input));
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RespForwardReply.Parser.ParseFrom([.. input, 0]));
        }

        foreach (var payload in new byte[][]
                 {
                     [], [.. "+OK\r\n:0\r\n"u8], [.. ":12x\r\n"u8], [.. "$5\r\nxyz\r\n"u8], [.. "$1\r\nx\r\n+OK\r\n"u8],
                 })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(payload, static input => _ = new RespForwardReply { Payload = input }.ToByteArray());
    }

    /// <summary>Checks that canonicalizes only one command and preserves binary data.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task PreservesOneBinaryCommand(CancellationToken token)
    {
        byte[] binary = [0, 255, 13, 10];
        byte[] pipeline = [.. "*03\r\n$03\r\nSET\r\n$1\r\nx\r\n$4\r\n"u8, .. binary, .. "\r\n*1\r\n$4\r\nPING\r\n"u8];
        await using var stream = new MemoryStream(pipeline);
        using var request = new RequestReader();
        _ = await Assert.That(await request.ReadAsync(stream, token)).IsEqualTo(ParseStatus.Done);
        var command = ForwardCommand.EncodeCommand(request);
        byte[] expected = [.. "*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$4\r\n"u8, .. binary, 13, 10];
        _ = await Assert.That(command.AsSpan().SequenceEqual(expected)).IsTrue();
        _ = await Assert.That(await request.ReadAsync(stream, token)).IsEqualTo(ParseStatus.Done);
        var id = RpcOperationIdentity.New();
        var original = Frame(in Route, command, id, "credential");
        var wire = original.ToByteArray();
        var copy = RespForwardFrame.Parser.ParseBorrowed(wire);
        wire.AsSpan().Clear();
        _ = await Assert.That(copy.Hint).IsEqualTo(Route);
        _ = await Assert.That(copy.OperationId).IsEqualTo(id);
        _ = await Assert.That(copy.ConnectionId).IsEqualTo(original.ConnectionId);
        _ = await Assert.That(string.Equals(copy.Credential, original.Credential, StringComparison.Ordinal)).IsTrue();
        _ = await Assert.That(copy.DeadlineUtcTicks).IsEqualTo(original.DeadlineUtcTicks);
        _ = await Assert.That(copy.Command.AsSpan().SequenceEqual(expected)).IsTrue();
        _ = await Assert.That((RequestReader.MaxArguments, RequestReader.MaxFrameBytes)).IsEqualTo((RespForwardFrame.MaxArguments, RespForwardFrame.MaxFrameBytes));
    }

    /// <summary>Checks that rejects missing authority invalid time and oversize credentials.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsBadAuthorityTimeAndCredentials()
    {
        byte[] get = [.. "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"u8];
        foreach (var route in new[]
                 {
                     Route with { Range = null },
                     Route with { Term = 1 },
                     Route with { Epoch = 0 },
                     Route with { Asking = false },
                     Route with { Range = Route.Range! with { ClearRevision = 1 } },
                     Route with { Range = Route.Range with { Configuration = 0 } },
                 })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((route, get), static state => _ = Frame(in state.route, state.get).ToByteArray());

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(get, static input => _ = Frame(in Route, input, "bad").ToByteArray());
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(get, static input => _ = Frame(in Route, input, ticks: 0).ToByteArray());
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(get, static input => _ = Frame(in Route, input, ticks: long.MaxValue).ToByteArray());
        var credential = new string('s', ConnectionAuthenticationProtocol.MaximumTokenBytes + 1);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((get, credential), static state => _ = Frame(in Route, state.get, credential: state.credential).ToByteArray());
        var bytes = Frame(in Route, get, credential: "private-token").ToByteArray();
        var offset = bytes.AsSpan().IndexOf("private-token"u8);
        bytes[offset] = 255;
        var error = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static data => _ = RespForwardFrame.Parser.ParseFrom(data));
        _ = await Assert.That(error.ToString().Contains("rivate-token", StringComparison.Ordinal)).IsFalse();
    }

    /// <summary>Checks that rejects wrong marker namespace hop and trailing data.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsWrongMarkerHopAndTrailingData()
    {
        byte[] get = [.. "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"u8];
        var bytes = Frame(in Route, get).ToByteArray();
        var copy = RespForwardFrame.Parser.ParseFrom(bytes);
        _ = await Assert.That(copy.Credential).IsNull();
        _ = await Assert.That(copy.OperationId).IsEqualTo(string.Empty);
        for (var i = 0; i < 11; i++)
        {
            byte[] damaged = [.. bytes];
            damaged[i] ^= 3;
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(damaged, static input => _ = RespForwardFrame.Parser.ParseFrom(input));
        }

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RespForwardReply.Parser.ParseFrom(input));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RespForwardFrame.Parser.ParseFrom(input.AsSpan(0, input.Length - 1)));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RespForwardFrame.Parser.ParseFrom([.. input, 0]));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(get, static input => _ = Frame(in Route, [.. input, .. input]).ToByteArray());
        _ = await Assert.That(static () => Frame(in Route, [.. "*1\r\n$9999999\r\n"u8]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(static () => Frame(in Route, [.. "*1\r\n$3\r\nGET\n\n"u8]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(static () => Frame(in Route, [.. "*0\r\n"u8]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(static () => Frame(in Route, new byte[RequestReader.MaxFrameBytes + 1]).ToByteArray()).Throws<InvalidDataException>();
    }

    private static RespForwardFrame Frame(in ClusterDirectHint hint, byte[] command, string id = "", string? credential = null, long ticks = 12345678) => new()
    {
        Hint = hint,
        OperationId = id,
        ConnectionId = "resp:123",
        Credential = credential,
        DeadlineUtcTicks = ticks,
        Command = command,
    };
}
