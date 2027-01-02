using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>The value of one slot. Scalars live inline and variable-length payloads own their bytes.</summary>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct SlotValue
{
    private const int JsonOverheadBytes = 56;
    private const long PayloadSuffix = 1L << 25;
    private static readonly byte[] DoubleMarker = new byte[1];

    private static readonly byte[] IntegerMarker = new byte[1];
    private static readonly byte[] ReferenceMarker = new byte[1];

    private readonly byte[]? _payload;

    private SlotValue(byte[]? payload, long bitsOrKind)
    {
        _payload = payload;
        Integer = bitsOrKind;
    }

    internal bool Boolean => Integer == 2;

    internal byte[] Bytes => IsSlice ? Memory.ToArray() : OwnedBytes;

    internal double Double => BitConverter.Int64BitsToDouble(Integer);

    internal long EstimatedPayloadBytes =>
        Kind switch
        {
            SlotValueKind.Null => 0,
            SlotValueKind.Boolean => sizeof(bool),
            SlotValueKind.Integer or SlotValueKind.Double => sizeof(long),
            SlotValueKind.Json => Memory.Length + JsonOverheadBytes,
            _ => Memory.Length,
        };

    internal long Integer { get; }

    internal bool IsPageRecord => IsSlice && (Integer & (1L << 24)) != 0;

    internal bool IsPayloadSuffix => IsSlice && (Integer & PayloadSuffix) != 0;

    internal bool IsReference => ReferenceEquals(_payload, ReferenceMarker);

    internal bool IsSlice => Integer < 0 && _payload != null && !ReferenceEquals(_payload, IntegerMarker) && !ReferenceEquals(_payload, DoubleMarker) && !IsReference;

    internal SlotValueKind Kind =>
        _payload switch
        {
            null => Integer == 0 ? SlotValueKind.Null : SlotValueKind.Boolean,
            var marker when ReferenceEquals(marker, ReferenceMarker) => ReferenceKind,
            var marker when ReferenceEquals(marker, IntegerMarker) => SlotValueKind.Integer,
            var marker when ReferenceEquals(marker, DoubleMarker) => SlotValueKind.Double,
            _ => Unsafe.BitCast<long, SlotValueKind>(IsSlice ? Integer & 7 : Integer),
        };

    internal ReadOnlyMemory<byte> Memory => IsSlice ? _payload!.AsMemory(SliceOffset, SliceLength) : OwnedBytes;

    internal SlotValueKind ReferenceKind => Unsafe.BitCast<long, SlotValueKind>(Integer & 7);

    internal long ReferenceValue => Integer >>> 3;

    private byte[] OwnedBytes => Kind is SlotValueKind.Text or SlotValueKind.Binary or SlotValueKind.Json ? _payload! : [];

    private int SliceLength => (Integer & PayloadSuffix) != 0 ? _payload!.Length - SliceOffset : int.CreateTruncating(Integer >>> 3) & 65535;

    private int SliceOffset => int.CreateTruncating(Integer >> 32) & int.MaxValue;

    internal static SlotValue FromBinary(byte[] owned) => new(owned, Unsafe.BitCast<SlotValueKind, long>(SlotValueKind.Binary));

    internal static SlotValue FromBoolean(bool value) => new(null, value ? 2 : 1);

    internal static SlotValue FromDouble(double value) => new(DoubleMarker, BitConverter.DoubleToInt64Bits(value));

    internal static SlotValue FromInteger(long value) => new(IntegerMarker, value);

    internal static SlotValue FromJson(ReadOnlyMemory<byte> json)
    {
        var bytes = MemoryMarshal.TryGetArray(json, out var slice) && slice.Array is { } array && slice.Count == array.Length ? array : json.ToArray();
        return new SlotValue(bytes, Unsafe.BitCast<SlotValueKind, long>(SlotValueKind.Json));
    }

    internal static SlotValue FromPage(SlotValueKind kind, byte[] page, int offset, int length, bool record = false) => new(
        page,
        long.MinValue | (record ? 1L << 24 : 0) | (long.CreateChecked(offset) << 32) | (long.CreateChecked(length) << 3) | Unsafe.BitCast<SlotValueKind, long>(kind));

    internal static SlotValue FromPayloadSuffix(SlotValueKind kind, byte[] payload, int offset) => new(
        payload,
        long.MinValue | PayloadSuffix | (long.CreateChecked(offset) << 32) | Unsafe.BitCast<SlotValueKind, long>(kind));

    /// <summary>Builds a value from raw bits produced by an identical-layout external value.</summary>
    /// <param name="payload">The payload array.</param>
    /// <param name="integer">The raw integer field.</param>
    /// <returns>The reconstructed slot value.</returns>
    internal static SlotValue FromRaw(byte[]? payload, long integer) => new(payload, integer);

    internal static SlotValue FromReference(long value, SlotValueKind kind) => new(ReferenceMarker, (value << 3) | Unsafe.BitCast<SlotValueKind, long>(kind));

    internal static SlotValue FromText(string text) => FromText(Encoding.UTF8.GetBytes(text));

    internal static SlotValue FromText(byte[] owned) => new(owned, Unsafe.BitCast<SlotValueKind, long>(SlotValueKind.Text));

    /// <summary>Gets the raw payload array and integer field, for lossless conversion at the adapter boundary.</summary>
    /// <returns>The raw payload array and the raw integer field.</returns>
    internal (byte[]? Payload, long Integer) RawBits() => (_payload, Integer);

    internal SlotValue ReadSlice(SlotValueKind kind, int relativeOffset, int length) => FromPage(
        kind,
        _payload!,
        (int.CreateTruncating(Integer >> 32) & int.MaxValue) + relativeOffset,
        length);
}
