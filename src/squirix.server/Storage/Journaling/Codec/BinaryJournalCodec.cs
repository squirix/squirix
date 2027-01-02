using System;
using System.Buffers.Binary;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Codec;

/// <summary>WAL v7 record codec. The block supplies the first sequence and the record index supplies the offset.</summary>
internal static class BinaryJournalCodec
{
    /// <summary>
    /// WAL v7 record layout: length i32 | complement i32 | unixMs i64 | opcode u8 | nsLen u16 | keyLen u16 | payloadLen i32,
    /// followed by the namespace bytes, the key bytes, and the operation payload bytes.
    /// </summary>
    internal const int FixedPrefixSize = PayloadLengthOffset + PayloadLengthPrefixSize;

    /// <summary>Maximum metadata size including three keys with 16-bit byte lengths.</summary>
    internal const int MaxRecordPrefixSize = FixedPrefixSize + (3 * ushort.MaxValue) + EvictedKeyLengthPrefixSize;

    private const int EvictedKeyLengthPrefixSize = sizeof(ushort);
    private const int KeyLengthOffset = NamespaceLengthOffset + NamespaceLengthPrefixSize;
    private const int KeyLengthPrefixSize = sizeof(ushort);

    private const int NamespaceLengthOffset = OpcodeOffset + OpcodeSize;
    private const int NamespaceLengthPrefixSize = sizeof(ushort);
    private const int OpcodeOffset = UnixMsOffset + UnixMsSize;
    private const int OpcodeSize = sizeof(byte);

    private const int PayloadLengthOffset = KeyLengthOffset + KeyLengthPrefixSize;
    private const int PayloadLengthPrefixSize = sizeof(int);

    private const int UnixMsOffset = 2 * sizeof(int);
    private const int UnixMsSize = sizeof(long);

    private const string UnknownJournalOpcodeMessage = "Unknown journal opcode.";

    internal static JournalRecord DecodeBlockRecord(byte[] payload, int start, int length, ulong sequence)
    {
        var record = DecodePrefix(payload.AsSpan(start, length), length, sequence, out var offset);
        record.PutPayload = new ReadOnlyMemory<byte>(payload, start + offset, length - offset);
        return record;
    }

    internal static int Encode(JournalRecord record, Span<byte> destination, in EncodeContext context)
    {
        var offset = WriteRecordPrefix(record, destination, in context);
        return WriteOperationPayload(record, destination, offset, in context);
    }

    internal static int EncodePutPrefix(JournalRecord record, Span<byte> destination, in EncodeContext context)
    {
        var offset = WriteRecordPrefix(record, destination, in context);
        return WritePutPrefix(record, destination, offset, in context);
    }

    internal static EncodeContext PrepareEncode(JournalRecord record) => EncodeContext.From(record);

    internal static void ValidateRecordPrefix(ReadOnlySpan<byte> prefix, int length, ulong sequence) =>
        _ = DecodePrefix(prefix, length, sequence, out _);

    private static NotSupportedException CreateOperationNotEncodableException() => new("Journal operation cannot be encoded.");

    private static string DecodeKey(ReadOnlySpan<byte> bytes) => System.Text.Unicode.Utf8.IsValid(bytes)
        ? Encoding.UTF8.GetString(bytes)
        : throw new InvalidDataException("Invalid UTF-8 in WAL key.");

    private static JournalRecord DecodePrefix(ReadOnlySpan<byte> body, int length, ulong sequence, out int offset)
    {
        var header = ReadCheckedFrameHeader(body, sequence);
        var cacheKey = ReadCacheKey(body, in header, out offset);
        ThrowIfPayloadTruncated(length, offset, header.PayloadLength);
        if (header.PayloadLength != length - offset)
            throw new InvalidDataException("WAL operation length does not match its record.");

        var operation = header.Opcode == JournalOpcode.Remove ? JournalOperationKind.Remove : JournalOperationKind.Put;
        if (operation == JournalOperationKind.Remove && header.PayloadLength != 0)
            throw new InvalidDataException("A WAL remove cannot carry a payload.");

        string? victim = null;
        if (header.Opcode == JournalOpcode.PutWithEviction)
        {
            if (header.PayloadLength < EvictedKeyLengthPrefixSize || body.Length - offset < EvictedKeyLengthPrefixSize)
                throw new InvalidDataException("Journal eviction key length is missing.");

            var size = BinaryPrimitives.ReadUInt16LittleEndian(body[offset..]);
            offset += EvictedKeyLengthPrefixSize;
            if (size > body.Length - offset)
                throw new InvalidDataException("Journal eviction key is truncated.");

            victim = DecodeKey(body.Slice(offset, size));
            offset += size;
        }

        return new JournalRecord
        {
            Sequence = header.Sequence,
            UnixMs = header.UnixMs,
            Operation = operation,
            Key = cacheKey,
            EvictedKey = victim,
        };
    }

    private static CacheKey ReadCacheKey(ReadOnlySpan<byte> frameBody, in FrameHeader header, out int offset)
    {
        ValidateKeyBounds(frameBody.Length, in header);
        offset = FixedPrefixSize;
        var ns = DecodeKey(frameBody.Slice(offset, header.NamespaceLength));
        offset += header.NamespaceLength;
        var key = DecodeKey(frameBody.Slice(offset, header.KeyLength));
        offset += header.KeyLength;
        return new CacheKey(ns, key);
    }

    private static FrameHeader ReadCheckedFrameHeader(ReadOnlySpan<byte> frameBody, ulong sequence)
    {
        if (frameBody.Length < FixedPrefixSize)
            throw new InvalidDataException("binary journal frame body is truncated.");

        var header = ReadFrameHeader(frameBody, sequence);

        // Recovery turns the frame time into a DateTime; a value no DateTimeOffset holds is damage, reported as such.
        return WireBounds.IsUnixMilliseconds(header.UnixMs) ? header : throw new InvalidDataException("binary journal frame timestamp is out of range.");
    }

    private static FrameHeader ReadFrameHeader(ReadOnlySpan<byte> frameBody, ulong seq)
    {
        var unixMs = BinaryPrimitives.ReadInt64LittleEndian(frameBody[UnixMsOffset..]);
        var opcode = JournalOpcodeWire.FromByte(frameBody[OpcodeOffset]);
        var nsLen = BinaryPrimitives.ReadUInt16LittleEndian(frameBody[NamespaceLengthOffset..]);
        var keyLen = BinaryPrimitives.ReadUInt16LittleEndian(frameBody[KeyLengthOffset..]);
        var payloadLen = BinaryPrimitives.ReadInt32LittleEndian(frameBody[PayloadLengthOffset..]);
        return new FrameHeader(seq, unixMs, opcode, nsLen, keyLen, payloadLen);
    }

    private static void ThrowIfPayloadTruncated(int frameLength, int offset, int payloadLen)
    {
        // Helpers slice the full frame buffer: reject a payload length that overruns the bounded
        // frame body first, so truncated frames cannot silently consume padded trailing bytes.
        if (!WireBounds.Fits(payloadLen, offset, frameLength))
            throw new InvalidDataException("binary journal frame payload is truncated.");
    }

    private static JournalOpcode ToOpcode(JournalRecord record)
    {
        var operation = record.Operation;
        return operation switch
        {
            JournalOperationKind.Put when record.EvictedKey != null => JournalOpcode.PutWithEviction,
            JournalOperationKind.Put => JournalOpcode.Put,
            JournalOperationKind.Remove => JournalOpcode.Remove,
            JournalOperationKind.AwaitDurabilityCommit => throw CreateOperationNotEncodableException(),
            JournalOperationKind.WaitForStartup => throw CreateOperationNotEncodableException(),
            JournalOperationKind.SnapshotCut => throw CreateOperationNotEncodableException(),
            _ => throw CreateOperationNotEncodableException(),
        };
    }

    private static void ValidateKeyBounds(int frameLength, in FrameHeader header)
    {
        if (header.NamespaceLength == 0)
            throw new InvalidDataException("binary journal mutation is missing its cache name.");

        if (!WireBounds.Fits(header.NamespaceLength + header.KeyLength, FixedPrefixSize, frameLength))
            throw new InvalidDataException("binary journal frame key is truncated.");
    }

    private static void WriteFixedPrefix(Span<byte> destination, JournalRecord record, int length, int nsLen, int keyLen, int payloadLen)
    {
        BinaryPrimitives.WriteInt32LittleEndian(destination, length);
        BinaryPrimitives.WriteInt32LittleEndian(destination[4..], ~length);
        BinaryPrimitives.WriteInt64LittleEndian(destination[UnixMsOffset..], record.UnixMs);
        destination[OpcodeOffset] = JournalOpcodeWire.ToWireValue(ToOpcode(record));
        BinaryPrimitives.WriteUInt16LittleEndian(destination[NamespaceLengthOffset..], Convert.ToUInt16(nsLen));
        BinaryPrimitives.WriteUInt16LittleEndian(destination[KeyLengthOffset..], Convert.ToUInt16(keyLen));
        BinaryPrimitives.WriteInt32LittleEndian(destination[PayloadLengthOffset..], payloadLen);
    }

    private static int WriteOperationPayload(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context) => record.Operation switch
    {
        JournalOperationKind.Put => WritePutPayload(record, destination, offset, in context),
        JournalOperationKind.Remove => offset,
        JournalOperationKind.AwaitDurabilityCommit or JournalOperationKind.WaitForStartup or JournalOperationKind.SnapshotCut =>
            throw CreateOperationNotEncodableException(),
        _ => throw CreateOperationNotEncodableException(),
    };

    /// <summary>Encodes a put mutation payload including the optional eviction key.</summary>
    /// <param name="record">The record to encode.</param>
    /// <param name="destination">The destination span.</param>
    /// <param name="offset">The payload offset within the destination.</param>
    /// <param name="context">The measured lengths of the record.</param>
    /// <returns>The offset after the encoded payload.</returns>
    private static int WritePutPayload(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context)
    {
        offset = WritePutPrefix(record, destination, offset, in context);
        var entry = record.PutPayload;
        entry.WriteTo(destination.Slice(offset, entry.Length));
        return offset + entry.Length;
    }

    private static int WritePutPrefix(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context) =>
        record.EvictedKey is { } evictedKey ? WriteStringField(evictedKey, context.EvictedKeyLength, destination, offset) : offset;

    private static int WriteRecordPrefix(JournalRecord record, Span<byte> destination, in EncodeContext context)
    {
        WriteFixedPrefix(destination, record, context.BodyLength, context.KeyNamespaceLength, context.KeyLength, context.PayloadUtf8Length);
        var offset = FixedPrefixSize;
        offset += Encoding.UTF8.GetBytes(record.Key.Namespace, destination[offset..]);
        return offset + Encoding.UTF8.GetBytes(record.Key.Key, destination[offset..]);
    }

    private static int WriteStringField(string value, int utf8Length, Span<byte> destination, int offset)
    {
        BinaryPrimitives.WriteUInt16LittleEndian(destination[offset..], ushort.CreateTruncating(utf8Length));
        offset += EvictedKeyLengthPrefixSize;
        return offset + Encoding.UTF8.GetBytes(value, destination[offset..]);
    }

    [Immutable]
    [StructLayout(LayoutKind.Auto)]
    private readonly record struct FrameHeader(ulong Sequence, long UnixMs, JournalOpcode Opcode, int NamespaceLength, int KeyLength, int PayloadLength);

    private static class JournalOpcodeWire
    {
        private const byte PutWire = 1;
        private const byte PutWithEvictionWire = 7;
        private const byte RemoveWire = 2;

        internal static JournalOpcode FromByte(byte value) => value switch
        {
            PutWire => JournalOpcode.Put,
            RemoveWire => JournalOpcode.Remove,
            PutWithEvictionWire => JournalOpcode.PutWithEviction,
            _ => throw new InvalidDataException(UnknownJournalOpcodeMessage),
        };

        internal static byte ToWireValue(JournalOpcode opcode) => opcode switch
        {
            JournalOpcode.Put => PutWire,
            JournalOpcode.Remove => RemoveWire,
            JournalOpcode.PutWithEviction => PutWithEvictionWire,
            _ => throw new InvalidDataException(UnknownJournalOpcodeMessage),
        };
    }
}
