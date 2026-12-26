using System;
using System.Buffers;
using System.Buffers.Text;
using Squirix.Server.Attributes;

namespace Squirix.Server.Networking.Resp;

[Immutable]
internal readonly record struct Response
{
    internal static readonly Response Ok = Encoded([.. "+OK\r\n"u8]);
    internal static readonly Response Arity = Encoded([.. "-ERR wrong number of arguments\r\n"u8]);
    internal static readonly Response Syntax = Encoded([.. "-ERR syntax error\r\n"u8]);
    internal static readonly Response Unknown = Encoded([.. "-ERR unknown command\r\n"u8]);
    internal static readonly Response NoAuth = Encoded([.. "-NOAUTH Authentication required.\r\n"u8]);
    internal static readonly Response WrongPass = Encoded([.. "-WRONGPASS invalid username-password pair\r\n"u8]);
    internal static readonly Response Busy = Encoded([.. "-BUSY server is busy\r\n"u8]);

    private readonly ReadOnlyMemory<byte> _data;
    private readonly ResponseKind _kind;
    private readonly long _number;

    private Response(ResponseKind kind, ReadOnlyMemory<byte> data = default, long number = 0)
    {
        _kind = kind;
        _data = data;
        _number = number;
    }

    internal int SizeHint =>
        _kind switch
        {
            ResponseKind.Bulk => _data.Length + 15,
            ResponseKind.Encoded => _data.Length,
            ResponseKind.Null => 5,
            _ => 23,
        };

    internal static Response Bulk(ReadOnlyMemory<byte> value) => new(ResponseKind.Bulk, value);

    internal static Response Encoded(byte[] value) => new(ResponseKind.Encoded, value);

    internal static Response Integer(long value) => new(ResponseKind.Integer, number: value);

    internal static void WriteArray(IBufferWriter<byte> buffer, int items) => AppendNumber(buffer, "*"u8[0], items);

    internal static void WriteMap(IBufferWriter<byte> buffer, int pairs, bool resp3) => AppendNumber(buffer, resp3 ? "%"u8[0] : "*"u8[0], resp3 ? pairs : checked(pairs * 2));

    internal void AppendTo(IBufferWriter<byte> buffer, bool resp3)
    {
        switch (_kind)
        {
            case ResponseKind.Null:
                buffer.Write(resp3 ? "_\r\n"u8 : "$-1\r\n"u8);
                break;
            case ResponseKind.Bulk:
                AppendNumber(buffer, "$"u8[0], _data.Length);
                buffer.Write(_data.Span);
                buffer.Write("\r\n"u8);
                break;
            case ResponseKind.Integer:
                AppendNumber(buffer, ":"u8[0], _number);
                break;
            case ResponseKind.Encoded:
                buffer.Write(_data.Span);
                break;
            default:
                throw new InvalidOperationException("Unknown response kind.");
        }
    }

    private static void AppendNumber(IBufferWriter<byte> buffer, byte prefix, long value)
    {
        Span<byte> bytes = stackalloc byte[23];
        bytes[0] = prefix;
        _ = Utf8Formatter.TryFormat(value, bytes[1..21], out var written);
        bytes[written + 1] = 13;
        bytes[written + 2] = 10;
        buffer.Write(bytes[..(written + 3)]);
    }
}
