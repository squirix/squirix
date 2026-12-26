using System;
using System.Buffers.Text;
using System.IO;

namespace Squirix.Server.Networking.Resp;

internal static class ForwardCommand
{
    internal static byte[] EncodeCommand(RequestReader request)
    {
        if (request.Count is < 1 or > RequestReader.MaxArguments)
            throw Invalid();

        Span<byte> header = stackalloc byte[16];
        var size = WriteNumber(header, "*"u8[0], request.Count);
        for (var i = 0; i < request.Count; i++)
        {
            var length = request[i].Length;
            size += WriteNumber(header, "$"u8[0], length) + length + 2;
        }

        if (size > RequestReader.MaxFrameBytes)
            throw Invalid();

        var command = GC.AllocateArray<byte>(size);
        var offset = WriteNumber(command, "*"u8[0], request.Count);
        for (var i = 0; i < request.Count; i++)
        {
            var data = request[i].Span;
            offset += WriteNumber(command.AsSpan(offset), "$"u8[0], data.Length);
            data.CopyTo(command.AsSpan(offset));
            offset += data.Length;
            "\r\n"u8.CopyTo(command.AsSpan(offset));
            offset += 2;
        }

        return command;
    }

    private static InvalidDataException Invalid() => new("Invalid RESP command.");

    private static int WriteNumber(Span<byte> destination, byte prefix, int value)
    {
        destination[0] = prefix;
        if (!Utf8Formatter.TryFormat(value, destination[1..], out var written))
            throw Invalid();

        "\r\n"u8.CopyTo(destination[(written + 1)..]);
        return written + 3;
    }
}
