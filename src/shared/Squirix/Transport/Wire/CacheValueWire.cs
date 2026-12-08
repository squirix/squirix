using System;
using System.Buffers.Text;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Squirix.Transport.Wire.Cache;
using Squirix.Transport.Wire.Codec;

namespace Squirix.Transport.Wire;

/// <summary>Builds and reads <see cref="CacheValue" /> messages: native scalars, owned opaque bytes and JSON text for structured values.</summary>
internal static class CacheValueWire
{
    /// <summary>The largest scalar JSON text written to the stack; longer values fall back to a heap array.</summary>
    internal const int StackScalarJsonBytes = 256;

    private const int MaxEscapedRuneBytes = 6;

    private const byte Backspace = 0x62;
    private const byte CarriageReturn = 0x72;
    private const byte FormFeed = 0x66;
    private const byte LineFeed = 0x6E;
    private const byte Quote = 0x22;
    private const byte ReverseSolidus = 0x5C;
    private const byte Tab = 0x74;
    private const byte UnicodeEscape = 0x75;
    private const byte ZeroDigit = 0x30;

    private static ReadOnlySpan<byte> NullJson => "null"u8;
    private static ReadOnlySpan<byte> TrueJson => "true"u8;
    private static ReadOnlySpan<byte> FalseJson => "false"u8;
    private static ReadOnlySpan<byte> HexDigits => "0123456789abcdef"u8;

    /// <summary>Builds an opaque binary wire value with an owned copy of the source.</summary>
    /// <param name="bytes">The source bytes, which the caller may reuse after this method returns.</param>
    /// <returns>A binary value independent of the source buffer, including when the source is empty.</returns>
    internal static CacheValue FromBinary(ReadOnlySpan<byte> bytes) => new() { BinaryValue = WireReader.CopyBytes(bytes) };

    /// <summary>Builds the wire form of a JSON element: a scalar element as its native kind, a number, an object or an array as its own text.</summary>
    /// <param name="element">The element.</param>
    /// <returns>The wire value; the text is copied out of the element document unchanged.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The element has an unknown kind.</exception>
    internal static CacheValue FromElement(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => Null(),
        JsonValueKind.True => new CacheValue { BoolValue = true },
        JsonValueKind.False => new CacheValue { BoolValue = false },
        JsonValueKind.String => new CacheValue { StringValue = element.GetString() ?? string.Empty },
        JsonValueKind.Number or JsonValueKind.Object or JsonValueKind.Array => new CacheValue { JsonUtf8 = ElementJson(element) },
        _ => throw new ArgumentOutOfRangeException(nameof(element), "Unsupported JSON value kind."),
    };

    /// <summary>Builds the wire form of JSON text without copying it.</summary>
    /// <param name="json">The JSON text; the caller never changes it again, because the message shares it.</param>
    /// <returns>A value of the JSON kind over <paramref name="json" />.</returns>
    internal static CacheValue FromJson(ReadOnlyMemory<byte> json) => new() { JsonUtf8 = json };

    /// <summary>Builds the wire form of a null value.</summary>
    /// <returns>A value of the null kind.</returns>
    internal static CacheValue Null() => new() { NullValue = NullValue.NullValue };

    /// <summary>Measures the JSON text of a scalar wire value.</summary>
    /// <param name="value">A value of a scalar kind or of the null kind.</param>
    /// <returns>The exact number of UTF-8 bytes <see cref="WriteScalarJson" /> writes.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The value has no scalar kind.</exception>
    internal static int GetScalarJsonLength(CacheValue value) => value.KindCase switch
    {
        CacheValue.KindOneofCase.StringValue => GetStringJsonLength(value.StringValue),
        CacheValue.KindOneofCase.BoolValue => value.BoolValue ? TrueJson.Length : FalseJson.Length,
        CacheValue.KindOneofCase.Int64Value => MeasureInt64(value.Int64Value),
        CacheValue.KindOneofCase.DoubleValue => MeasureDouble(value.DoubleValue),
        CacheValue.KindOneofCase.NullValue => NullJson.Length,
        _ => throw new ArgumentOutOfRangeException(nameof(value), value.KindCase, "The cache value has no scalar kind."),
    };

    /// <summary>Writes a scalar wire value as JSON text, so a reader of another type can deserialize it.</summary>
    /// <param name="value">A value of a scalar kind or of the null kind.</param>
    /// <param name="destination">The destination, at least <see cref="GetScalarJsonLength" /> bytes long.</param>
    /// <returns>The number of bytes written.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The value has no scalar kind, or a double is not a finite JSON number.</exception>
    internal static int WriteScalarJson(CacheValue value, Span<byte> destination) => value.KindCase switch
    {
        CacheValue.KindOneofCase.StringValue => WriteString(value.StringValue, destination),
        CacheValue.KindOneofCase.BoolValue => WriteLiteral(value.BoolValue ? TrueJson : FalseJson, destination),
        CacheValue.KindOneofCase.Int64Value => WriteInt64(value.Int64Value, destination),
        CacheValue.KindOneofCase.DoubleValue => WriteDouble(value.DoubleValue, destination),
        CacheValue.KindOneofCase.NullValue => WriteLiteral(NullJson, destination),
        _ => throw new ArgumentOutOfRangeException(nameof(value), value.KindCase, "The cache value has no scalar kind."),
    };

    /// <summary>Copies the raw text of an object, array or number element without parsing or rewriting it.</summary>
    /// <param name="element">A defined element.</param>
    /// <returns>A copy of the element text that the element document may release safely.</returns>
    private static ReadOnlyMemory<byte> ElementJson(JsonElement element) => WireReader.CopyBytes(JsonMarshal.GetRawUtf8Value(element));

    private static int GetStringJsonLength(string text)
    {
        var total = GetEscapedLength(text) + 2;
        return total <= int.MaxValue
            ? Convert.ToInt32(total)
            : throw new ArgumentOutOfRangeException(nameof(text), "The string is too large for a JSON cache value.");
    }

    private static long GetEscapedLength(string text)
    {
        Span<byte> scratch = stackalloc byte[MaxEscapedRuneBytes];
        long length = 0;
        foreach (var rune in text.EnumerateRunes())
            length += EncodeRune(scratch, rune);

        return length;
    }

    private static int MeasureDouble(double value)
    {
        Span<byte> text = stackalloc byte[32];
        return FormatDouble(value, text);
    }

    private static int MeasureInt64(long value)
    {
        Span<byte> text = stackalloc byte[20];
        return FormatInt64(value, text);
    }

    private static int WriteDouble(double value, Span<byte> destination) => FormatDouble(value, destination);

    private static int FormatDouble(double value, Span<byte> destination)
    {
        if (!double.IsFinite(value))
            throw new ArgumentOutOfRangeException(nameof(value), value, "The value is not a finite JSON number.");

        _ = Utf8Formatter.TryFormat(value, destination, out var written);
        return written;
    }

    private static int WriteInt64(long value, Span<byte> destination) => FormatInt64(value, destination);

    private static int FormatInt64(long value, Span<byte> destination)
    {
        _ = Utf8Formatter.TryFormat(value, destination, out var written);
        return written;
    }

    private static int WriteLiteral(ReadOnlySpan<byte> literal, Span<byte> destination)
    {
        literal.CopyTo(destination);
        return literal.Length;
    }

    private static int WriteString(string text, Span<byte> destination)
    {
        var position = 0;
        destination[position++] = Quote;
        foreach (var rune in text.EnumerateRunes())
            position += EncodeRune(destination[position..], rune);

        destination[position++] = Quote;
        return position;
    }

    private static int EncodeRune(Span<byte> destination, Rune rune)
    {
        switch (rune.Value)
        {
            case '"':
                return WriteEscape(destination, Quote);
            case '\\':
                return WriteEscape(destination, ReverseSolidus);
            case '\b':
                return WriteEscape(destination, Backspace);
            case '\f':
                return WriteEscape(destination, FormFeed);
            case '\n':
                return WriteEscape(destination, LineFeed);
            case '\r':
                return WriteEscape(destination, CarriageReturn);
            case '\t':
                return WriteEscape(destination, Tab);
            case < 0x20:
                return WriteUnicodeEscape(destination, rune.Value);
            case < 0x80:
                destination[0] = byte.CreateTruncating(rune.Value);
                return 1;
            default:
                return rune.EncodeToUtf8(destination);
        }
    }

    private static int WriteEscape(Span<byte> destination, byte escaped)
    {
        destination[0] = ReverseSolidus;
        destination[1] = escaped;
        return 2;
    }

    private static int WriteUnicodeEscape(Span<byte> destination, int value)
    {
        destination[0] = ReverseSolidus;
        destination[1] = UnicodeEscape;
        destination[2] = ZeroDigit;
        destination[3] = ZeroDigit;
        destination[4] = HexDigits[value >> 4];
        destination[5] = HexDigits[value & 0xF];
        return 6;
    }
}
