using System;
using System.Buffers.Text;
using System.IO;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>A single cache reply, never a stream of pipelined RESP messages.</summary>
internal sealed class RespForwardReply : WireMessage
{
    internal static WireParser<RespForwardReply> Parser { get; } = new(Read);

    internal required byte[] Payload { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        Validate(Payload);
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte((byte)'f');
        writer.Bytes(Payload);
    }

    private static RespForwardReply Read(ref WireReader reader)
    {
        if (!reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) || reader.Byte() != 1 || reader.Byte() != (byte)'f')
            throw Invalid();

        var payload = RespForwardFrame.ReadPayload(ref reader);
        Validate(payload);
        return new RespForwardReply { Payload = payload };
    }

    private static void Validate(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length is < 3 or > RespForwardFrame.MaxFrameBytes || !bytes.EndsWith("\r\n"u8))
            throw Invalid();

        if (bytes.SequenceEqual("_\r\n"u8) || bytes.SequenceEqual("$-1\r\n"u8))
            return;

        var content = bytes[1..^2];
        var valid = bytes[0] switch
        {
            (byte)'+' or (byte)'-' => !content.IsEmpty && !content.ContainsAny((byte)13, (byte)10),
            (byte)':' => Utf8Parser.TryParse(content, out long _, out var read) && read == content.Length,
            (byte)'$' => RespForwardFrame.ReadBulk(ref bytes) && bytes.IsEmpty,
            _ => false,
        };
        if (!valid)
            throw Invalid();
    }

    private static InvalidDataException Invalid() => new("Invalid RESP forwarding reply.");
}
