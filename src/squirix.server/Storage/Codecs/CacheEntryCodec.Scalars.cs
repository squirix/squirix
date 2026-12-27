using System;
using System.Buffers.Binary;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;
using Squirix.Server.Core;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Codecs;

internal static partial class CacheEntryCodec
{
    internal static int WriteStoredPrefix(in StoredValue value, Span<byte> destination)
    {
        var kind = CacheEntryValueEncoding.PayloadKind(value.Kind);
        return CacheEntryValueWriteCodec.WritePayloadPrefix(kind, value.Memory.Length, destination);
    }

    /// <summary>Value encoding helpers for <see cref="CacheEntryCodec" />.</summary>
    private static class CacheEntryValueEncoding
    {
        internal static int ComputeLength(object? value) => value switch
        {
            StoredValue stored => StoredLength(in stored),
            null => 1,
            bool => 2,
            string s => 1 + 4 + Encoding.UTF8.GetByteCount(s),
            byte[] bytes => 1 + 4 + bytes.Length,
            sbyte or byte or short or ushort or int or uint or long => 1 + 8,
            float or double => 1 + 8,
            _ => ComputeDecimalOrStructuredLength(value),
        };

        internal static int StoredLength(in StoredValue stored) => stored.Kind switch
        {
            StoredValueKind.Null => 1,
            StoredValueKind.Boolean => 2,
            StoredValueKind.Integer or StoredValueKind.Double => 9,
            _ => 5 + stored.Memory.Length,
        };

        internal static bool TryReadValue<T>(ReadOnlySpan<byte> source, bool materialize, byte[]? ownedFrame, out T? value, out int bytesRead)
        {
            value = default;
            if (typeof(T) != typeof(StoredValue) || !materialize)
                return TryReadInternal(source, materialize, out var decoded, out bytesRead) && (!materialize || TryCoerceTo(decoded, out value));

            if (!TryReadStored(source, ownedFrame, out var stored, out bytesRead))
                return false;
            value = Unsafe.As<StoredValue, T>(ref stored);
            return true;
        }

        internal static int WriteInternal(object? value, Span<byte> destination) => value switch
        {
            StoredValue stored => WriteStored(in stored, destination),
            null => CacheEntryValueWriteCodec.WriteNull(destination),
            bool b => CacheEntryValueWriteCodec.WriteBool(b, destination),
            string s => CacheEntryValueWriteCodec.WriteString(s, destination),
            byte[] bytes => CacheEntryValueWriteCodec.WritePayload(ValueKind.Bytes, bytes, destination),
            sbyte or byte or short or ushort or int or uint or long => CacheEntryValueWriteCodec.WriteInt64(value, destination),
            float or double => CacheEntryValueWriteCodec.WriteDouble(value, destination),
            _ => WriteDecimalOrStructuredValue(value, destination),
        };

        internal static byte PayloadKind(StoredValueKind kind) => kind switch
        {
            StoredValueKind.Text => ValueKind.String,
            StoredValueKind.Binary => ValueKind.Bytes,
            StoredValueKind.Json => ValueKind.Json,
            _ => throw new InvalidOperationException("Invalid stored payload kind."),
        };

        internal static int WriteStored(in StoredValue value, Span<byte> destination) => value.Kind switch
        {
            StoredValueKind.Null => CacheEntryValueWriteCodec.WriteNull(destination),
            StoredValueKind.Boolean => CacheEntryValueWriteCodec.WriteBool(value.Boolean, destination),
            StoredValueKind.Integer => CacheEntryValueWriteCodec.WriteBits(ValueKind.Int64, value.Integer, destination),
            StoredValueKind.Double => CacheEntryValueWriteCodec.WriteBits(ValueKind.Double, value.Integer, destination),
            _ => CacheEntryValueWriteCodec.WritePayload(PayloadKind(value.Kind), value.Memory.Span, destination),
        };

        private static int ComputeDecimalOrStructuredLength(object value) => value switch
        {
            decimal m => 1 + 2 + Encoding.UTF8.GetByteCount(m.ToString(CultureInfo.InvariantCulture)),
            JsonUtf8Value json => 1 + 4 + json.Length,
            _ => ComputeLength(NodeCacheEntry<object?>.NormalizeValue(value)),
        };

        private static TTarget Reinterpret<TTarget, TValue>(TValue value)
            where TValue : struct => Unsafe.As<TValue, TTarget>(ref value);

        private static bool TryCoerceFloatingPoint<T>(object value, out T? result)
        {
            if (value is not double number)
            {
                result = default;
                return false;
            }

            if (typeof(T) == typeof(double))
            {
                result = Reinterpret<T, double>(number);
                return true;
            }

            result = Reinterpret<T, float>(Convert.ToSingle(number));
            return true;
        }

        private static bool TryCoerceInteger<T>(object value, out T? result)
        {
            if (value is not long number)
            {
                result = default;
                return false;
            }

            if (typeof(T) == typeof(long))
            {
                result = Reinterpret<T, long>(number);
                return true;
            }

            if (number is < int.MinValue or > int.MaxValue)
            {
                result = default;
                return false;
            }

            result = Reinterpret<T, int>(int.CreateTruncating(number));
            return true;
        }

        private static bool TryCoerceNumeric<T>(object value, out T? result)
        {
            if (typeof(T) == typeof(int) || typeof(T) == typeof(long))
                return TryCoerceInteger(value, out result);

            if (typeof(T) == typeof(float) || typeof(T) == typeof(double))
                return TryCoerceFloatingPoint(value, out result);

            result = default;
            return false;
        }

        private static bool TryCoerceTo<T>(object? value, out T? result)
        {
            if (value == null)
            {
                result = default;
                return true;
            }

            if (value is not T ok)
                return TryCoerceNumeric(value, out result);
            result = ok;
            return true;
        }

        private static bool TryReadInternal(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            return !source.IsEmpty && source[0] switch
            {
                ValueKind.Null => CacheEntryValueReadCodec.TryReadNullValue(out value, out bytesRead),
                ValueKind.Bool => CacheEntryValueReadCodec.TryReadBoolValue(source, materialize, out value, out bytesRead),
                ValueKind.String => CacheEntryValueReadCodec.TryReadStringValue(source, materialize, out value, out bytesRead),
                ValueKind.Bytes => CacheEntryValueReadCodec.TryReadBytesValue(source, materialize, out value, out bytesRead),
                ValueKind.Int64 => CacheEntryValueReadCodec.TryReadInt64Value(source, materialize, out value, out bytesRead),
                ValueKind.Double => CacheEntryValueReadCodec.TryReadDoubleValue(source, materialize, out value, out bytesRead),
                ValueKind.Decimal => CacheEntryValueReadCodec.TryReadDecimalValue(source, materialize, out value, out bytesRead),
                ValueKind.Json => CacheEntryValueReadCodec.TryReadJsonValue(source, materialize, out value, out bytesRead),
                _ => false,
            };
        }

        private static bool TryReadStored(ReadOnlySpan<byte> source, byte[]? ownedFrame, out StoredValue value, out int bytesRead)
        {
            value = default;
            bytesRead = 0;
            if (source.IsEmpty)
                return false;

            switch (source[0])
            {
                case ValueKind.Null:
                    bytesRead = 1;
                    return true;
                case ValueKind.Bool when source.Length >= 2:
                    value = StoredValue.FromBoolean(source[1] != 0);
                    bytesRead = 2;
                    return true;
                case ValueKind.Int64 when source.Length >= 9:
                    value = StoredValue.FromInteger(BinaryPrimitives.ReadInt64LittleEndian(source[1..]));
                    bytesRead = 9;
                    return true;
                case ValueKind.Double when source.Length >= 9:
                    value = StoredValue.FromDouble(BinaryPrimitives.ReadDoubleLittleEndian(source[1..]));
                    bytesRead = 9;
                    return true;
                case ValueKind.Bytes:
                case ValueKind.String:
                case ValueKind.Json:
                    return TryReadStoredPayload(source, ownedFrame, out value, out bytesRead);
                default:
                    return false;
            }
        }

        private static bool TryReadStoredPayload(ReadOnlySpan<byte> source, byte[]? ownedFrame, out StoredValue value, out int bytesRead)
        {
            value = default;
            bytesRead = 0;
            if (!TagEncoding.TryReadUtf32Prefixed(source[1..], out var payload, out var length))
                return false;

            var kind = source[0] switch
            {
                ValueKind.Bytes => StoredValueKind.Binary,
                ValueKind.Json => StoredValueKind.Json,
                _ => StoredValueKind.Text,
            };

            // Span equality checks identity and bounds. Never retain padding or a different array with equal content.
            if (kind == StoredValueKind.Text && !Utf8.IsValid(payload))
            {
                value = StoredValue.FromText(Encoding.UTF8.GetString(payload));
            }
            else if (ownedFrame != null && !payload.IsEmpty && payload.Length <= ownedFrame.Length && payload == ownedFrame.AsSpan(ownedFrame.Length - payload.Length))
            {
                value = StoredValue.FromPayloadSuffix(kind, ownedFrame, ownedFrame.Length - payload.Length);
            }
            else
            {
                var copy = BufferEx.CopyToOwned(payload);
                value = kind switch
                {
                    StoredValueKind.Binary => StoredValue.FromBinary(copy),
                    StoredValueKind.Json => StoredValue.FromOwnedJson(copy),
                    _ => StoredValue.FromText(copy),
                };
            }

            bytesRead = 1 + length;
            return true;
        }

        private static int WriteDecimalOrStructuredValue(object value, Span<byte> destination) => value switch
        {
            decimal m => CacheEntryValueWriteCodec.WriteDecimal(m, destination),
            JsonUtf8Value json => CacheEntryValueWriteCodec.WritePayload(ValueKind.Json, json.Bytes.Span, destination),
            _ => WriteInternal(NodeCacheEntry<object?>.NormalizeValue(value), destination),
        };
    }

    /// <summary>Read-side value decoding helpers for <see cref="CacheEntryCodec" />.</summary>
    private static class CacheEntryValueReadCodec
    {
        internal static bool TryReadBoolValue(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (source.Length < 2)
                return false;

            if (materialize)
                value = source[1] != 0;
            bytesRead = 2;
            return true;
        }

        internal static bool TryReadBytesValue(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (!TagEncoding.TryReadUtf32Prefixed(source[1..], out var rawBytes, out var rawBytesRead))
                return false;

            if (materialize)
                value = BufferEx.CopyToOwned(rawBytes);
            bytesRead = 1 + rawBytesRead;
            return true;
        }

        internal static bool TryReadDecimalValue(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (!TagEncoding.TryReadUtf8Prefixed(source[1..], true, out var decimalText, out var decimalBytesRead))
                return false;

            if (!decimal.TryParse(decimalText, NumberStyles.Float, CultureInfo.InvariantCulture, out var decimalValue))
                return false;

            if (materialize)
                value = decimalValue;
            bytesRead = 1 + decimalBytesRead;
            return true;
        }

        internal static bool TryReadDoubleValue(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (source.Length < 1 + 8)
                return false;

            if (materialize)
                value = BinaryPrimitives.ReadDoubleLittleEndian(source[1..]);
            bytesRead = 1 + 8;
            return true;
        }

        internal static bool TryReadInt64Value(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (source.Length < 1 + 8)
                return false;

            if (materialize)
                value = BinaryPrimitives.ReadInt64LittleEndian(source[1..]);
            bytesRead = 1 + 8;
            return true;
        }

        internal static bool TryReadJsonValue(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (!TagEncoding.TryReadUtf32Prefixed(source[1..], out var json, out var jsonBytesRead))
                return false;

            // The source is a pooled or windowed buffer that is overwritten once the caller moves on, so the value copies the bytes.
            if (materialize)
                value = JsonUtf8Value.FromCopy(json);

            bytesRead = 1 + jsonBytesRead;
            return true;
        }

        internal static bool TryReadNullValue(out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 1;
            return true;
        }

        internal static bool TryReadStringValue(ReadOnlySpan<byte> source, bool materialize, out object? value, out int bytesRead)
        {
            value = null;
            bytesRead = 0;
            if (!TagEncoding.TryReadUtf32Prefixed(source[1..], out var stringBytes, out var stringBytesRead))
                return false;

            if (materialize)
                value = Encoding.UTF8.GetString(stringBytes);

            bytesRead = 1 + stringBytesRead;
            return true;
        }
    }

    /// <summary>Write-side value encoding helpers for <see cref="CacheEntryCodec" />.</summary>
    private static class CacheEntryValueWriteCodec
    {
        internal static int WriteBits(byte kind, long bits, Span<byte> destination)
        {
            destination[0] = kind;
            BinaryPrimitives.WriteInt64LittleEndian(destination[1..], bits);
            return 1 + sizeof(long);
        }

        internal static int WriteBool(bool value, Span<byte> destination)
        {
            destination[0] = ValueKind.Bool;
            destination[1] = value ? True : False;

            return 2;
        }

        internal static int WriteDecimal(decimal value, Span<byte> destination)
        {
            destination[0] = ValueKind.Decimal;
            return 1 + TagEncoding.WriteUtf8Prefixed(value.ToString(CultureInfo.InvariantCulture), destination[1..]);
        }

        internal static int WriteDouble(object value, Span<byte> destination)
        {
            destination[0] = ValueKind.Double;
            BinaryPrimitives.WriteDoubleLittleEndian(destination[1..], Convert.ToDouble(value, CultureInfo.InvariantCulture));
            return 1 + 8;
        }

        internal static int WriteInt64(object value, Span<byte> destination)
        {
            destination[0] = ValueKind.Int64;
            BinaryPrimitives.WriteInt64LittleEndian(destination[1..], Convert.ToInt64(value, CultureInfo.InvariantCulture));
            return 1 + 8;
        }

        internal static int WriteNull(Span<byte> destination)
        {
            destination[0] = ValueKind.Null;
            return 1;
        }

        internal static int WritePayload(byte kind, ReadOnlySpan<byte> bytes, Span<byte> destination)
        {
            var offset = WritePayloadPrefix(kind, bytes.Length, destination);
            bytes.CopyTo(destination[offset..]);
            return offset + bytes.Length;
        }

        internal static int WritePayloadPrefix(byte kind, int length, Span<byte> destination)
        {
            destination[0] = kind;
            BinaryPrimitives.WriteUInt32LittleEndian(destination[1..], uint.CreateTruncating(length));
            return 1 + sizeof(uint);
        }

        internal static int WriteString(string value, Span<byte> destination)
        {
            destination[0] = ValueKind.String;
            return 1 + TagEncoding.WriteUtf32PrefixedString(value, destination[1..]);
        }
    }

    /// <summary>Tagged cache-value kinds in binary snapshot/journal payloads.</summary>
    private static class ValueKind
    {
        /// <summary>Boolean value.</summary>
        internal const byte Bool = 1;

        /// <summary>Raw byte array value.</summary>
        internal const byte Bytes = 3;

        /// <summary>Decimal serialized as invariant text.</summary>
        internal const byte Decimal = 6;

        /// <summary>IEEE double value.</summary>
        internal const byte Double = 5;

        /// <summary>64-bit integer value.</summary>
        internal const byte Int64 = 4;

        /// <summary>One JSON value kept as the UTF-8 text the client sent, after a u32 length.</summary>
        internal const byte Json = 7;

        /// <summary>Null value.</summary>
        internal const byte Null = 0;

        /// <summary>UTF-8 string value.</summary>
        internal const byte String = 2;
    }
}
