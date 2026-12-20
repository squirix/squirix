using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Runtime.Contracts;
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
        Range = new(Guid.NewGuid(), Guid.NewGuid(), 12, Guid.NewGuid(), ulong.MaxValue),
    };

    [Test]
    public async Task CanonicalizesOnlyOneCommandAndPreservesBinaryData(CancellationToken token)
    {
        byte[] binary = [0, 255, 13, 10];
        byte[] pipeline = [.. "*03\r\n$03\r\nSET\r\n$1\r\nx\r\n$4\r\n"u8, .. binary, .. "\r\n*1\r\n$4\r\nPING\r\n"u8];
        using var stream = new MemoryStream(pipeline);
        using var request = new RequestReader();
        _ = await Assert.That(await request.ReadAsync(stream, token)).IsEqualTo(ParseStatus.Done);
        var command = RespForwardCommand.EncodeCommand(request);
        byte[] expected = [.. "*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$4\r\n"u8, .. binary, 13, 10];
        _ = await Assert.That(command.AsSpan().SequenceEqual(expected)).IsTrue();
        _ = await Assert.That(await request.ReadAsync(stream, token)).IsEqualTo(ParseStatus.Done);
        var id = RpcOperationIdentity.New();
        var original = Frame(Route, command, id, "credential");
        var wire = original.ToByteArray();
        var copy = RespForwardFrame.Parser.ParseBorrowed(wire);
        wire.AsSpan().Clear();
        _ = await Assert.That(copy.Hint).IsEqualTo(Route);
        _ = await Assert.That(copy.OperationId).IsEqualTo(id);
        _ = await Assert.That(copy.ConnectionId).IsEqualTo(original.ConnectionId);
        _ = await Assert.That(copy.Credential == original.Credential).IsTrue();
        _ = await Assert.That(copy.DeadlineUtcTicks).IsEqualTo(original.DeadlineUtcTicks);
        _ = await Assert.That(copy.Command.AsSpan().SequenceEqual(expected)).IsTrue();
        _ = await Assert.That(RequestReader.MaxArguments).IsEqualTo(RespForwardFrame.MaxArguments);
        _ = await Assert.That(RequestReader.MaxFrameBytes).IsEqualTo(RespForwardFrame.MaxFrameBytes);
    }

    [Test]
    public async Task RejectsWrongMarkerNamespaceHopAndTrailingData()
    {
        byte[] get = [.. "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"u8];
        var bytes = Frame(Route, get).ToByteArray();
        var copy = RespForwardFrame.Parser.ParseFrom(bytes);
        _ = await Assert.That(copy.Credential).IsNull();
        _ = await Assert.That(copy.OperationId).IsEqualTo(string.Empty);
        for (var i = 0; i < 11; i++)
        {
            var damaged = bytes.AsSpan().ToArray();
            damaged[i] ^= 3;
            _ = await Assert.That(() => RespForwardFrame.Parser.ParseFrom(damaged)).Throws<InvalidDataException>();
        }

        _ = await Assert.That(() => RespForwardReply.Parser.ParseFrom(bytes)).Throws<InvalidDataException>();
        _ = await Assert.That(() => RespForwardFrame.Parser.ParseFrom(bytes.AsSpan(0, bytes.Length - 1))).Throws<InvalidDataException>();
        _ = await Assert.That(() => RespForwardFrame.Parser.ParseFrom([.. bytes, 0])).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, [.. get, .. get]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, [.. "*1\r\n$9999999\r\n"u8]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, [.. "*1\r\n$3\r\nGET\n\n"u8]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, [.. "*0\r\n"u8]).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, new byte[RequestReader.MaxFrameBytes + 1]).ToByteArray()).Throws<InvalidDataException>();
    }

    [Test]
    public async Task RejectsMissingAuthorityInvalidTimeAndOversizeCredentials()
    {
        byte[] get = [.. "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"u8];
        foreach (var route in new[]
        {
            Route with { Range = null },
            Route with { Term = 1 },
            Route with { Epoch = 0 },
            Route with { Asking = false },
            Route with { Range = Route.Range! with { ClearRevision = 1 } },
            Route with { Range = Route.Range! with { Configuration = 0 } },
        })
            _ = await Assert.That(() => Frame(route, get).ToByteArray()).Throws<InvalidDataException>();

        _ = await Assert.That(() => Frame(Route, get, "bad").ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, get, ticks: 0).ToByteArray()).Throws<InvalidDataException>();
        _ = await Assert.That(() => Frame(Route, get, ticks: long.MaxValue).ToByteArray()).Throws<InvalidDataException>();
        var credential = new string('s', ConnectionAuthenticationProtocol.MaximumTokenBytes + 1);
        _ = await Assert.That(() => Frame(Route, get, credential: credential).ToByteArray()).Throws<InvalidDataException>();
        var bytes = Frame(Route, get, credential: "private-token").ToByteArray();
        var offset = bytes.AsSpan().IndexOf("private-token"u8);
        bytes[offset] = 255;
        try
        {
            _ = RespForwardFrame.Parser.ParseFrom(bytes);
            throw new InvalidOperationException("Accepted malformed credential.");
        }
        catch (InvalidDataException error)
        {
            _ = await Assert.That(error.ToString().Contains("rivate-token", StringComparison.Ordinal)).IsFalse();
        }
    }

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
            _ = await Assert.That(() => RespForwardFrame.Parser.ParseFrom(bytes)).Throws<InvalidDataException>();
            _ = await Assert.That(() => RespForwardReply.Parser.ParseFrom([.. bytes, 0])).Throws<InvalidDataException>();
        }

        foreach (var payload in new byte[][]
        {
            [], [.. "+OK\r\n:0\r\n"u8], [.. ":12x\r\n"u8], [.. "$5\r\nxyz\r\n"u8], [.. "$1\r\nx\r\n+OK\r\n"u8],
        })
            _ = await Assert.That(() => new RespForwardReply { Payload = payload }.ToByteArray()).Throws<InvalidDataException>();
    }

    private static RespForwardFrame Frame(ClusterDirectHint hint, byte[] command, string id = "", string? credential = null, long ticks = 12345678) =>
        new()
        {
            Hint = hint,
            OperationId = id,
            ConnectionId = "resp:123",
            Credential = credential,
            DeadlineUtcTicks = ticks,
            Command = command,
        };
}
