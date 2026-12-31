using System.IO;
using System.Runtime.CompilerServices;

namespace Squirix.Networking.Scurry;

internal sealed class GetValueAsyncResponse : WireMessage
{
    private const int FoundFlag = 1;
    private const int ValueFlag = 2;

    internal static GetValueAsyncResponse Missing { get; } = new();

    internal static WireParser<GetValueAsyncResponse> Parser { get; } = new(Read);

    internal bool Found { get; init; }

    internal CacheValue? Value { get; init; }

    internal static GetValueAsyncResponse FromOwnedRawPayload(byte flags, byte[] payload) => new()
    {
        Found = (flags & FoundFlag) != 0,
        Value = HasBinaryPayload(flags) ? CacheValue.FromOwnedBinary(payload) : CacheValueWire.FromJson(payload),
    };

    internal static bool HasBinaryPayload(byte flags) => (flags & ~FoundFlag) == PresentKind(CacheValue.KindOneofCase.BinaryValue);

    internal static bool HasRawPayload(byte flags) => HasBinaryPayload(flags) || (flags & ~FoundFlag) == PresentKind(CacheValue.KindOneofCase.JsonUtf8);

    internal override void Encode(ref WireWriter writer)
    {
        var value = Value;
        if (!Found && value == null)
            return;

        var flags = Found ? FoundFlag : 0;
        if (value != null)
            flags |= PresentKind(value.KindCase);

        writer.Byte(byte.CreateTruncating(flags));
        value?.EncodePayload(ref writer, true);
    }

    private static int PresentKind(CacheValue.KindOneofCase kind) => ValueFlag | (Unsafe.BitCast<CacheValue.KindOneofCase, byte>(kind) << 2);

    private static GetValueAsyncResponse Read(ref WireReader reader)
    {
        if (reader.Remaining == 0)
            return Missing;

        var flags = reader.Flags(31);
        var kind = Unsafe.BitCast<byte, CacheValue.KindOneofCase>(byte.CreateTruncating(flags >> 2));
        CacheValue? value = null;
        if ((flags & ValueFlag) != 0)
            value = CacheValue.ReadPayload(ref reader, kind, true);
        else if (kind != CacheValue.KindOneofCase.None)
            throw new InvalidDataException("Cache value kind requires a value.");

        return new GetValueAsyncResponse { Found = (flags & FoundFlag) != 0, Value = value };
    }
}
