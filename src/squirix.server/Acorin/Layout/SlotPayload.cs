using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;
using Squirix.Server.Acorin.Primitives;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Acorin.Layout;

/// <summary>Holds the logical key and value. A packed record stores the key’s UTF-8 bytes alongside the encoded value.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
/// <param name="Key">The key, or just its namespace for a packed record.</param>
/// <param name="Value">The cached value or a reference to its packed record.</param>
internal readonly record struct SlotPayload<T>(SlotKey Key, T? Value)
{
    internal SlotKey FullKey => IsPacked ? Key with { Key = KeyText(Value) } : Key;

    private bool IsPacked => typeof(T) == typeof(SlotValue) && AsStored(Value).IsPageRecord;

    internal static SlotValue AsStored(T? value) => Unsafe.As<T?, SlotValue>(ref value);

    internal static T? Unpack(T? raw)
    {
        if (typeof(T) != typeof(SlotValue))
            return raw;
        var value = AsStored(raw);
        if (!value.IsPageRecord)
            return raw;
        var keyLength = BinaryPrimitives.ReadUInt16LittleEndian(value.Memory.Span);
        return AsGeneric(PackedValue.ReadRecord(in value, sizeof(ushort) + keyLength));
    }

    internal static T? AsGeneric(SlotValue value) => Unsafe.As<SlotValue, T?>(ref value);

    internal (ulong Hash, int Length) MeasureKey()
    {
        if (!IsPacked)
            return (RangePartitioner.Hash(Key.Key), Encoding.UTF8.GetByteCount(Key.Key));

        var bytes = KeyBytes(Value);
        return (RangePartitioner.HashUtf8(bytes), bytes.Length);
    }

    internal bool Matches(SlotKey key) => IsPacked
        ? string.Equals(Key.Namespace, key.Namespace, StringComparison.Ordinal) && Matches(Value, key.Key)
        : Key.Equals(key);

    internal bool Matches(in CacheLookupKey key) =>
        string.Equals(Key.Namespace, key.CacheName, StringComparison.Ordinal) &&
        (IsPacked, key.Utf8.IsEmpty) switch
        {
            (true, false) => KeyBytes(Value).SequenceEqual(key.Utf8),
            (true, true) => Matches(Value, key.Chars),
            (false, false) => MatchesUtf8(key.Utf8, Key.Key),
            _ => Key.Key.AsSpan().SequenceEqual(key.Chars),
        };

    private static string KeyText(T? raw) => PackedValue.KeyEncoding.GetString(KeyBytes(raw));

    private static bool Matches(T? raw, ReadOnlySpan<char> key) => MatchesUtf8(KeyBytes(raw), key);

    private static bool MatchesUtf8(ReadOnlySpan<byte> saved, ReadOnlySpan<char> key)
    {
        if (saved.Length == key.Length)
            return Ascii.Equals(saved, key);
        if (saved.Length < key.Length)
            return false;
        if (key.Length > 256)
            return MatchesLongKey(saved, key);

        Span<char> chars = stackalloc char[key.Length];
        return Utf8.ToUtf16(saved, chars, out _, out var written) == OperationStatus.Done &&
            chars[..written].SequenceEqual(key);
    }

    private static bool MatchesLongKey(ReadOnlySpan<byte> saved, ReadOnlySpan<char> remaining)
    {
        Span<char> chars = stackalloc char[256];
        while (true)
        {
            var status = Utf8.ToUtf16(saved, chars, out var consumed, out var written);
            if (!remaining.StartsWith(chars[..written], StringComparison.Ordinal))
                return false;
            remaining = remaining[written..];
            if (status == OperationStatus.Done)
                return remaining.IsEmpty;
            if (status != OperationStatus.DestinationTooSmall || consumed == 0)
                return false;
            saved = saved[consumed..];
        }
    }

    private static ReadOnlySpan<byte> KeyBytes(T? raw)
    {
        var data = AsStored(raw).Memory.Span;
        return data.Slice(sizeof(ushort), BinaryPrimitives.ReadUInt16LittleEndian(data));
    }
}
