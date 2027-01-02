using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Squirix.Server.Attributes;

namespace Squirix.Server.Core;

/// <summary>The value of one server entry. Scalars live inline and variable-length payloads own their bytes.</summary>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct StoredValue
{
    private const long PayloadSuffix = 1L << 25;
    private static readonly byte[] AcorinMarker = new byte[1];
    private static readonly byte[] DoubleMarker = new byte[1];

    /// <summary>Identifies an inline integer whose full 64 bits are available for data.</summary>
    private static readonly byte[] IntegerMarker = new byte[1];

    private static readonly byte[] ReferenceMarker = new byte[1];

    private readonly byte[]? _payload;

    private StoredValue(byte[]? payload, long bitsOrKind)
    {
        _payload = payload;
        Integer = bitsOrKind;
    }

    internal StoredValueKind AcorinKind => Unsafe.BitCast<long, StoredValueKind>(Integer & 7);

    internal bool Boolean => Integer == 2;

    internal byte[] Bytes => IsSlice ? Memory.ToArray() : OwnedBytes;

    internal double Double => BitConverter.Int64BitsToDouble(Integer);

    internal long EstimatedPayloadBytes =>
        Kind switch
        {
            StoredValueKind.Null => 0,
            StoredValueKind.Boolean => sizeof(bool),
            StoredValueKind.Integer or StoredValueKind.Double => sizeof(long),
            StoredValueKind.Json => Memory.Length + JsonUtf8Value.OverheadBytes,
            _ => Memory.Length,
        };

    internal long Integer { get; }

    internal bool IsAcorinReference => ReferenceEquals(_payload, AcorinMarker);

    internal bool IsPageRecord => IsSlice && (Integer & (1L << 24)) != 0;

    internal bool IsPageSlice => IsSlice && (Integer & PayloadSuffix) == 0;

    internal bool IsReference => ReferenceEquals(_payload, ReferenceMarker);

    internal bool IsSlice => Integer < 0 && _payload != null && !ReferenceEquals(_payload, IntegerMarker) && !ReferenceEquals(_payload, DoubleMarker) && !IsReference;

    internal StoredValueKind Kind =>
        _payload switch
        {
            null => Integer == 0 ? StoredValueKind.Null : StoredValueKind.Boolean,
            var marker when ReferenceEquals(marker, ReferenceMarker) => ReferenceKind,
            var marker when ReferenceEquals(marker, AcorinMarker) => AcorinKind,
            var marker when ReferenceEquals(marker, IntegerMarker) => StoredValueKind.Integer,
            var marker when ReferenceEquals(marker, DoubleMarker) => StoredValueKind.Double,
            _ => Unsafe.BitCast<long, StoredValueKind>(IsSlice ? Integer & 7 : Integer),
        };

    internal ReadOnlyMemory<byte> Memory => IsSlice ? _payload!.AsMemory(SliceOffset, SliceLength) : OwnedBytes;

    internal StoredValueKind ReferenceKind => Unsafe.BitCast<long, StoredValueKind>(Integer & 7);

    internal long ReferenceValue => Integer >>> 3;

    private byte[] OwnedBytes
    {
        get
        {
            if (_payload is not { } payload || ReferenceEquals(payload, IntegerMarker) || ReferenceEquals(payload, DoubleMarker))
                return [];

            var kind = ReferenceEquals(payload, AcorinMarker) ? AcorinKind : Unsafe.BitCast<long, StoredValueKind>(Integer);
            return kind is StoredValueKind.Text or StoredValueKind.Binary or StoredValueKind.Json ? payload : [];
        }
    }

    private int SliceLength => (Integer & PayloadSuffix) != 0 ? _payload!.Length - SliceOffset : int.CreateTruncating(Integer >>> 3) & 65535;

    private int SliceOffset => int.CreateTruncating(Integer >> 32) & int.MaxValue;

    internal static StoredValue FromBinary(byte[] owned) => new(owned, Unsafe.BitCast<StoredValueKind, long>(StoredValueKind.Binary));

    internal static StoredValue FromBoolean(bool value) => new(null, value ? 2 : 1);

    internal static StoredValue FromDouble(double value) => new(DoubleMarker, BitConverter.DoubleToInt64Bits(value));

    internal static StoredValue FromInteger(long value) => new(IntegerMarker, value);

    internal static StoredValue FromJson(ReadOnlyMemory<byte> json)
    {
        var bytes = MemoryMarshal.TryGetArray(json, out var slice) && slice.Array is { } array && slice.Count == array.Length ? array : json.ToArray();
        return FromOwnedJson(bytes);
    }

    internal static StoredValue FromOwnedJson(byte[] bytes) => new(bytes, Unsafe.BitCast<StoredValueKind, long>(StoredValueKind.Json));

    internal static StoredValue FromPage(StoredValueKind kind, byte[] page, int offset, int length, bool record = false) => new(
        page,
        long.MinValue | (record ? 1L << 24 : 0) | (long.CreateChecked(offset) << 32) | (long.CreateChecked(length) << 3) | Unsafe.BitCast<StoredValueKind, long>(kind));

    internal static StoredValue FromPayloadSuffix(StoredValueKind kind, byte[] payload, int offset) => new(
        payload,
        long.MinValue | PayloadSuffix | (long.CreateChecked(offset) << 32) | Unsafe.BitCast<StoredValueKind, long>(kind));

    /// <summary>Builds a value from raw bits produced by an identical-layout slot value.</summary>
    /// <param name="payload">The payload array.</param>
    /// <param name="integer">The raw integer field.</param>
    /// <returns>The reconstructed stored value.</returns>
    internal static StoredValue FromRaw(byte[]? payload, long integer) => new(payload, integer);

    internal static StoredValue FromReference(long value, StoredValueKind kind) => new(ReferenceMarker, (value << 3) | Unsafe.BitCast<StoredValueKind, long>(kind));

    internal static StoredValue FromText(string text) => FromText(Encoding.UTF8.GetBytes(text));

    internal static StoredValue FromText(byte[] owned) => new(owned, Unsafe.BitCast<StoredValueKind, long>(StoredValueKind.Text));

    /// <summary>Gets the raw payload array and integer field, for lossless conversion at the engine adapter boundary.</summary>
    /// <returns>The raw payload array and the raw integer field.</returns>
    internal (byte[]? Payload, long Integer) RawBits() => (_payload, Integer);

    internal StoredValue ReadSlice(StoredValueKind kind, int relativeOffset, int length) => FromPage(
        kind,
        _payload!,
        (int.CreateTruncating(Integer >> 32) & int.MaxValue) + relativeOffset,
        length);
}
