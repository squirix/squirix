using System;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Layout;

/// <summary>Encodes a slot value as kind → fixed-width scalar or length-prefixed bytes. Byte format matches the external compact encoding.</summary>
internal static class PackedValue
{
    private const byte LongLength = byte.MaxValue;

    internal static Encoding KeyEncoding { get; } = new UTF8Encoding(false, true);

    internal static int EncodedLength(in SlotValue value) => value.Kind switch
    {
        SlotValueKind.Null => 1,
        SlotValueKind.Boolean => 2,
        SlotValueKind.Integer or SlotValueKind.Double => 1 + sizeof(long),
        SlotValueKind.Text or SlotValueKind.Binary or SlotValueKind.Json => BlobSize(value.Memory.Length),
        _ => throw new InvalidOperationException("Unknown slot value kind."),
    };

    internal static void Write(Span<byte> destination, in SlotValue value)
    {
        var kind = value.Kind;
        destination[0] = byte.CreateChecked(Unsafe.BitCast<SlotValueKind, long>(kind));
        var body = destination[1..];
        switch (kind)
        {
            case SlotValueKind.Null:
                return;
            case SlotValueKind.Boolean:
                body[0] = Convert.ToByte(value.Boolean);
                return;
            case SlotValueKind.Integer:
            case SlotValueKind.Double:
                BinaryPrimitives.WriteInt64LittleEndian(body, value.Integer);
                return;
            case SlotValueKind.Text:
            case SlotValueKind.Binary:
            case SlotValueKind.Json:
                WriteBlob(body, value.Memory.Span);
                return;
            default:
                throw new InvalidOperationException("Unknown slot value kind.");
        }
    }

    internal static SlotValue Read(ReadOnlySpan<byte> source)
    {
        var kind = Unsafe.BitCast<long, SlotValueKind>(source[0]);
        var body = source[1..];
        return kind switch
        {
            SlotValueKind.Null => default,
            SlotValueKind.Boolean => SlotValue.FromBoolean(body[0] != 0),
            SlotValueKind.Integer => SlotValue.FromInteger(BinaryPrimitives.ReadInt64LittleEndian(body)),
            SlotValueKind.Double => SlotValue.FromDouble(BinaryPrimitives.ReadDoubleLittleEndian(body)),
            SlotValueKind.Text => SlotValue.FromText(ReadOwnedBlob(body)),
            SlotValueKind.Binary => SlotValue.FromBinary(ReadOwnedBlob(body)),
            SlotValueKind.Json => SlotValue.FromJson(ReadOwnedBlob(body)),
            _ => throw new InvalidOperationException("Unknown packed slot value tag."),
        };
    }

    internal static SlotValue ReadRecord(in SlotValue record, int offset)
    {
        var source = record.Memory.Span[offset..];
        var kind = Unsafe.BitCast<long, SlotValueKind>(source[0]);
        if (kind is not (SlotValueKind.Text or SlotValueKind.Binary or SlotValueKind.Json))
            return Read(source);

        var length = source[1];
        return length == LongLength
            ? record.ReadSlice(kind, offset + 6, BinaryPrimitives.ReadInt32LittleEndian(source[2..]))
            : record.ReadSlice(kind, offset + 2, length);
    }

    private static int BlobSize(int length) => checked(2 + length + (length < LongLength ? 0 : sizeof(int)));

    private static void WriteBlob(Span<byte> destination, ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length < LongLength)
        {
            destination[0] = byte.CreateChecked(bytes.Length);
            bytes.CopyTo(destination[1..]);
            return;
        }

        destination[0] = LongLength;
        BinaryPrimitives.WriteInt32LittleEndian(destination[1..], bytes.Length);
        bytes.CopyTo(destination[5..]);
    }

    private static byte[] ReadOwnedBlob(ReadOnlySpan<byte> body)
    {
        var bytes = body[0] == LongLength
            ? body.Slice(5, BinaryPrimitives.ReadInt32LittleEndian(body[1..]))
            : body.Slice(1, body[0]);
        var owned = GC.AllocateUninitializedArray<byte>(bytes.Length);
        bytes.CopyTo(owned);
        return owned;
    }
}
