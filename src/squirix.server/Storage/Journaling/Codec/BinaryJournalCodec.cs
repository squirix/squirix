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

/// <summary>Binary frame body codec for a pipelined journal (SJRN v1 file header).</summary>
internal static class BinaryJournalCodec
{
    /// <summary>
    /// SJRN v1 frame body layout: seq u64 | unixMs i64 | opcode u8 | nsLen u16 | keyLen u16 | payloadLen i32,
    /// followed by the namespace bytes, the key bytes, and the operation payload bytes.
    /// </summary>
    internal const int FixedPrefixSize = PayloadLengthOffset + PayloadLengthPrefixSize;

    private const int EvictedKeyLengthPrefixSize = sizeof(ushort);
    private const int FingerprintLengthPrefixSize = sizeof(ushort);
    private const int KeyLengthOffset = NamespaceLengthOffset + NamespaceLengthPrefixSize;
    private const int KeyLengthPrefixSize = sizeof(ushort);

    private const int NamespaceLengthOffset = OpcodeOffset + OpcodeSize;
    private const int NamespaceLengthPrefixSize = sizeof(ushort);
    private const int OpcodeOffset = UnixMsOffset + UnixMsSize;
    private const int OpcodeSize = sizeof(byte);

    /// <summary>Idempotency payload length-prefix sizes.</summary>
    private const int OperationIdLengthPrefixSize = sizeof(ushort);

    private const int PayloadLengthOffset = KeyLengthOffset + KeyLengthPrefixSize;
    private const int PayloadLengthPrefixSize = sizeof(int);
    private const int ResponseLengthPrefixSize = sizeof(int);

    /// <summary>Fixed-prefix field offsets.</summary>
    private const int SequenceOffset = 0;

    /// <summary>Fixed-prefix field sizes.</summary>
    private const int SequenceSize = sizeof(ulong);

    private const int UnixMsOffset = SequenceOffset + SequenceSize;

    private const int UnixMsSize = sizeof(long);

    private const string UnknownJournalOpcodeMessage = "Unknown journal opcode.";

    internal static JournalRecord Decode(byte[] frameBuffer, int frameLength)
    {
        var frameBody = SliceFrameBody(frameBuffer, frameLength);
        var header = ReadCheckedFrameHeader(frameBody);
        var cacheKey = ReadCacheKey(frameBody, in header, out var offset);
        ThrowIfPayloadTruncated(frameBody.Length, offset, header.PayloadLength);
        return DispatchDecode(frameBuffer, frameBody, in header, cacheKey, offset);
    }

    internal static JournalRecord DecodeBlockRecord(byte[] payload, int start, int length, ulong sequence)
    {
        var body = payload.AsSpan(start, length);
        var header = ReadCheckedFrameHeader(body) with { Sequence = sequence };
        var cacheKey = ReadCacheKey(body, in header, out var offset);
        if (header.PayloadLength != length - offset)
            throw new InvalidDataException("WAL operation length does not match its record.");

        // Decoded entry and response slices retain the block array, so both offsets must be absolute.
        var record = DispatchDecode(payload, payload, in header, cacheKey, start + offset);
        return PrepareEncode(record).BodyLength == length
            ? record
            : throw new InvalidDataException("WAL operation has an invalid encoded length.");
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

    /// <summary>
    /// Reads only the sequence of a frame body. Checks the fixed prefix, the timestamp range, the opcode and that the key and payload fit the
    /// frame, as <see cref="Decode" /> does; the operation payload contents are not parsed, and replay still validates them.
    /// </summary>
    /// <param name="prefix">The initial bytes of the checksum-verified body.</param>
    /// <param name="frameLength">The full frame body length in bytes.</param>
    /// <returns>The journal sequence of the frame.</returns>
    /// <exception cref="InvalidDataException">Thrown when the frame prefix is invalid or the key or payload overruns the frame.</exception>
    internal static ulong ReadSequence(ReadOnlySpan<byte> prefix, int frameLength)
    {
        var header = ReadCheckedFrameHeader(prefix[..Math.Min(prefix.Length, frameLength)]);
        ValidateKeyBounds(frameLength, in header);
        ThrowIfPayloadTruncated(frameLength, FixedPrefixSize + header.NamespaceLength + header.KeyLength, header.PayloadLength);
        return header.Sequence;
    }

    private static NotSupportedException CreateOperationNotEncodableException() => new("Journal operation cannot be encoded.");

    private static JournalRecord DecodeIdempotencyOutcome(ulong seq, long unixMs, CacheKey cacheKey, byte[] frameBuffer, ReadOnlySpan<byte> frameBody, int offset, int payloadLen)
    {
        var payload = frameBody.Slice(offset, payloadLen);
        var pOff = 0;
        if (payload.Length < OperationIdLengthPrefixSize)
            throw new InvalidDataException("idempotency outcome operation id length is missing.");
        var opIdLen = BinaryPrimitives.ReadUInt16LittleEndian(payload[pOff..]);
        pOff += OperationIdLengthPrefixSize;
        if (!WireBounds.Fits(opIdLen + FingerprintLengthPrefixSize, pOff, payload.Length))
            throw new InvalidDataException("idempotency outcome operation id or fingerprint length is truncated.");
        var operationId = Encoding.UTF8.GetString(payload.Slice(pOff, opIdLen));
        pOff += opIdLen;
        var fpLen = BinaryPrimitives.ReadUInt16LittleEndian(payload[pOff..]);
        pOff += FingerprintLengthPrefixSize;
        if (!WireBounds.Fits(fpLen + ResponseLengthPrefixSize, pOff, payload.Length))
            throw new InvalidDataException("idempotency outcome fingerprint or response length is truncated.");
        var fingerprint = Encoding.UTF8.GetString(payload.Slice(pOff, fpLen));
        pOff += fpLen;
        var respLen = BinaryPrimitives.ReadInt32LittleEndian(payload[pOff..]);
        pOff += ResponseLengthPrefixSize;
        if (!WireBounds.Fits(respLen, pOff, payload.Length))
            throw new InvalidDataException("idempotency outcome response bytes are truncated.");
        var responseBytes = frameBuffer.AsMemory(offset + pOff, respLen);

        return new JournalRecord
        {
            Sequence = seq,
            UnixMs = unixMs,
            Operation = JournalOperationKind.IdempotencyOutcome,
            Key = cacheKey,
            IdempotencyOperationId = operationId,
            IdempotencyFingerprint = fingerprint,
            IdempotencyResponseBytes = responseBytes,
        };
    }

    private static JournalRecord DecodeIdempotencyStarted(ulong seq, long unixMs, CacheKey cacheKey, ReadOnlySpan<byte> frameBody, int offset, int payloadLen)
    {
        var payload = frameBody.Slice(offset, payloadLen);
        var pOff = 0;
        if (payload.Length < OperationIdLengthPrefixSize)
            throw new InvalidDataException("idempotency started operation id length is missing.");
        var opIdLen = BinaryPrimitives.ReadUInt16LittleEndian(payload[pOff..]);
        pOff += OperationIdLengthPrefixSize;
        if (!WireBounds.Fits(opIdLen + FingerprintLengthPrefixSize, pOff, payload.Length))
            throw new InvalidDataException("idempotency started operation id or fingerprint length is truncated.");
        var operationId = Encoding.UTF8.GetString(payload.Slice(pOff, opIdLen));
        pOff += opIdLen;
        var fpLen = BinaryPrimitives.ReadUInt16LittleEndian(payload[pOff..]);
        pOff += FingerprintLengthPrefixSize;
        if (!WireBounds.Fits(fpLen, pOff, payload.Length))
            throw new InvalidDataException("idempotency started fingerprint is truncated.");
        var fingerprint = Encoding.UTF8.GetString(payload.Slice(pOff, fpLen));

        return new JournalRecord
        {
            Sequence = seq,
            UnixMs = unixMs,
            Operation = JournalOperationKind.IdempotencyStarted,
            Key = cacheKey,
            IdempotencyOperationId = operationId,
            IdempotencyFingerprint = fingerprint,
        };
    }

    /// <summary>Decodes a mutation frame carrying a write-ahead operation-id prefix.</summary>
    /// <param name="opcode">The mutation opcode with an operation-id prefix.</param>
    /// <param name="seq">The monotonic journal sequence number.</param>
    /// <param name="unixMs">The operation timestamp in Unix milliseconds.</param>
    /// <param name="cacheKey">The cache key for the operation.</param>
    /// <param name="frameBuffer">The frame bytes containing the payload.</param>
    /// <param name="offset">The payload offset within the frame.</param>
    /// <param name="payloadLen">The payload length in bytes.</param>
    /// <returns>The decoded journal record stamped with the mutation operation id.</returns>
    /// <exception cref="InvalidDataException">When the operation-id prefix is truncated.</exception>
    private static JournalRecord DecodeMutationPrefixed(JournalOpcode opcode, ulong seq, long unixMs, CacheKey cacheKey, byte[] frameBuffer, int offset, int payloadLen)
    {
        var mutationOperationId = MutationOperationIdCodec.DecodeMutationOperationId(frameBuffer.AsSpan(offset, payloadLen), out var mutationFingerprint, out var prefixLength);
        var stamp = new MutationStamp(mutationOperationId, mutationFingerprint, prefixLength);
        return opcode switch
        {
            JournalOpcode.PutWithEvictionAndMutationOperationId => DecodePutWithEviction(seq, unixMs, cacheKey, frameBuffer, offset, payloadLen, in stamp),
            JournalOpcode.PutWithMutationOperationId => DecodePut(seq, unixMs, cacheKey, frameBuffer, offset, payloadLen, in stamp),
            JournalOpcode.RemoveWithMutationOperationId => DecodeMutationWithoutPayload(seq, unixMs, cacheKey, JournalOperationKind.Remove, payloadLen, in stamp),
            JournalOpcode.Put => throw new InvalidDataException(UnknownJournalOpcodeMessage),
            JournalOpcode.Remove => throw new InvalidDataException(UnknownJournalOpcodeMessage),
            JournalOpcode.IdempotencyOutcome => throw new InvalidDataException(UnknownJournalOpcodeMessage),
            JournalOpcode.IdempotencyStarted => throw new InvalidDataException(UnknownJournalOpcodeMessage),
            _ => throw new InvalidDataException(UnknownJournalOpcodeMessage),
        };
    }

    private static JournalRecord DecodeMutationWithoutPayload(ulong seq, long unixMs, CacheKey cacheKey, JournalOperationKind operation, int payloadLen, in MutationStamp stamp)
    {
        return payloadLen < stamp.PrefixLength
            ? throw new InvalidDataException("mutation frame payload is truncated.")
            : new JournalRecord { Sequence = seq, UnixMs = unixMs, Operation = operation, Key = cacheKey, MutationOperationId = stamp.OperationId, MutationFingerprint = stamp.Fingerprint };
    }

    private static JournalRecord DecodePut(ulong seq, long unixMs, CacheKey cacheKey, byte[] frameBuffer, int offset, int payloadLen, in MutationStamp stamp)
    {
        var entryStart = offset + stamp.PrefixLength;
        var entryLength = payloadLen - stamp.PrefixLength;
        return (entryLength < 0, !WireBounds.Fits(entryLength, entryStart, frameBuffer.Length)) switch
        {
            (true, _) => throw new InvalidDataException("binary journal put frame has invalid payload length."),
            (false, true) => throw new InvalidDataException("binary journal put frame is truncated."),
            (false, false) => new JournalRecord
            {
                Sequence = seq,
                UnixMs = unixMs,
                Operation = JournalOperationKind.Put,
                Key = cacheKey,
                MutationOperationId = stamp.OperationId,
                MutationFingerprint = stamp.Fingerprint,
                PutEntryBytes = entryLength > 0 ? frameBuffer.AsMemory(entryStart, entryLength) : ReadOnlyMemory<byte>.Empty,
            },
        };
    }

    private static JournalRecord DecodePutWithEviction(ulong seq, long unixMs, CacheKey cacheKey, byte[] frameBuffer, int offset, int payloadLen, in MutationStamp stamp)
    {
        var payload = frameBuffer.AsSpan(offset, payloadLen);
        if (!WireBounds.Fits(EvictedKeyLengthPrefixSize, stamp.PrefixLength, payload.Length))
            throw new InvalidDataException("Journal eviction key length is missing.");

        var start = stamp.PrefixLength + EvictedKeyLengthPrefixSize;
        var length = BinaryPrimitives.ReadUInt16LittleEndian(payload[stamp.PrefixLength..]);
        if (!WireBounds.Fits(length, start, payload.Length))
            throw new InvalidDataException("Journal eviction key is truncated.");

        var record = DecodePut(seq, unixMs, cacheKey, frameBuffer, offset, payloadLen, stamp with { PrefixLength = start + length });
        record.EvictedKey = Encoding.UTF8.GetString(payload.Slice(start, length));
        return record;
    }

    private static JournalRecord DispatchDecode(byte[] frameBuffer, ReadOnlySpan<byte> frameBody, in FrameHeader header, CacheKey cacheKey, int offset)
    {
        var payloadLen = header.PayloadLength;
        return header.Opcode switch
        {
            JournalOpcode.Put => DecodePut(header.Sequence, header.UnixMs, cacheKey, frameBuffer, offset, payloadLen, default),
            JournalOpcode.PutWithEviction => DecodePutWithEviction(header.Sequence, header.UnixMs, cacheKey, frameBuffer, offset, payloadLen, default),
            JournalOpcode.PutWithMutationOperationId or JournalOpcode.PutWithEvictionAndMutationOperationId or JournalOpcode.RemoveWithMutationOperationId =>
                DecodeMutationPrefixed(header.Opcode, header.Sequence, header.UnixMs, cacheKey, frameBuffer, offset, payloadLen),
            JournalOpcode.Remove => DecodeMutationWithoutPayload(header.Sequence, header.UnixMs, cacheKey, JournalOperationKind.Remove, payloadLen, default),
            JournalOpcode.IdempotencyOutcome => DecodeIdempotencyOutcome(header.Sequence, header.UnixMs, cacheKey, frameBuffer, frameBody, offset, payloadLen),
            JournalOpcode.IdempotencyStarted => DecodeIdempotencyStarted(header.Sequence, header.UnixMs, cacheKey, frameBody, offset, payloadLen),
            _ => throw new InvalidDataException(UnknownJournalOpcodeMessage),
        };
    }

    private static int EncodeIdempotencyOutcome(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context)
    {
        var respBytes = record.IdempotencyResponseBytes.Span;

        offset = WriteStringField(record.IdempotencyOperationId!, context.OperationIdLength, destination, offset);
        offset = WriteStringField(record.IdempotencyFingerprint!, context.FingerprintLength, destination, offset);
        BinaryPrimitives.WriteInt32LittleEndian(destination[offset..], respBytes.Length);
        offset += ResponseLengthPrefixSize;
        respBytes.CopyTo(destination[offset..]);
        return offset + respBytes.Length;
    }

    /// <summary>Encodes an idempotency outcome or started payload.</summary>
    /// <param name="record">The record to encode.</param>
    /// <param name="destination">The destination span.</param>
    /// <param name="offset">The payload offset within the destination.</param>
    /// <param name="context">The measured lengths of the record.</param>
    /// <returns>The offset after the encoded payload.</returns>
    private static int EncodeIdempotencyPayload(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context) =>
        record.Operation == JournalOperationKind.IdempotencyOutcome
            ? EncodeIdempotencyOutcome(record, destination, offset, in context)
            : EncodeIdempotencyStarted(record, destination, offset, in context);

    private static int EncodeIdempotencyStarted(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context)
    {
        offset = WriteStringField(record.IdempotencyOperationId!, context.OperationIdLength, destination, offset);
        return WriteStringField(record.IdempotencyFingerprint ?? string.Empty, context.FingerprintLength, destination, offset);
    }

    private static CacheKey ReadCacheKey(ReadOnlySpan<byte> frameBody, in FrameHeader header, out int offset)
    {
        ValidateKeyBounds(frameBody.Length, in header);
        offset = FixedPrefixSize;
        var ns = Encoding.UTF8.GetString(frameBody.Slice(offset, header.NamespaceLength));
        offset += header.NamespaceLength;
        var key = Encoding.UTF8.GetString(frameBody.Slice(offset, header.KeyLength));
        offset += header.KeyLength;
        return new CacheKey(ns, key);
    }

    private static FrameHeader ReadCheckedFrameHeader(ReadOnlySpan<byte> frameBody)
    {
        if (frameBody.Length < FixedPrefixSize)
            throw new InvalidDataException("binary journal frame body is truncated.");

        var header = ReadFrameHeader(frameBody);

        // Recovery turns the frame time into a DateTime; a value no DateTimeOffset holds is damage, reported as such.
        return WireBounds.IsUnixMilliseconds(header.UnixMs) ? header : throw new InvalidDataException("binary journal frame timestamp is out of range.");
    }

    private static FrameHeader ReadFrameHeader(ReadOnlySpan<byte> frameBody)
    {
        var seq = BinaryPrimitives.ReadUInt64LittleEndian(frameBody);
        var unixMs = BinaryPrimitives.ReadInt64LittleEndian(frameBody[UnixMsOffset..]);
        var opcode = JournalOpcodeWire.FromByte(frameBody[OpcodeOffset]);
        var nsLen = BinaryPrimitives.ReadUInt16LittleEndian(frameBody[NamespaceLengthOffset..]);
        var keyLen = BinaryPrimitives.ReadUInt16LittleEndian(frameBody[KeyLengthOffset..]);
        var payloadLen = BinaryPrimitives.ReadInt32LittleEndian(frameBody[PayloadLengthOffset..]);
        return new FrameHeader(seq, unixMs, opcode, nsLen, keyLen, payloadLen);
    }

    private static Span<byte> SliceFrameBody(byte[] frameBuffer, int frameLength)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(frameLength, frameBuffer.Length);
        return frameBuffer.AsSpan(SequenceOffset, frameLength);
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
        var hasOperationId = record.MutationOperationId != null;
        return operation switch
        {
            JournalOperationKind.Put when record.EvictedKey != null => hasOperationId ? JournalOpcode.PutWithEvictionAndMutationOperationId : JournalOpcode.PutWithEviction,
            JournalOperationKind.Put => hasOperationId ? JournalOpcode.PutWithMutationOperationId : JournalOpcode.Put,
            JournalOperationKind.Remove => hasOperationId ? JournalOpcode.RemoveWithMutationOperationId : JournalOpcode.Remove,
            JournalOperationKind.IdempotencyOutcome => JournalOpcode.IdempotencyOutcome,
            JournalOperationKind.IdempotencyStarted => JournalOpcode.IdempotencyStarted,
            JournalOperationKind.AwaitDurabilityCommit => throw CreateOperationNotEncodableException(),
            JournalOperationKind.WaitForStartup => throw CreateOperationNotEncodableException(),
            JournalOperationKind.SnapshotCut => throw CreateOperationNotEncodableException(),
            JournalOperationKind.UnderSnapshotBarrier => throw CreateOperationNotEncodableException(),
            _ => throw CreateOperationNotEncodableException(),
        };
    }

    private static void ValidateKeyBounds(int frameLength, in FrameHeader header)
    {
        if (header is { NamespaceLength: 0, Opcode: not (JournalOpcode.IdempotencyOutcome or JournalOpcode.IdempotencyStarted) })
            throw new InvalidDataException("binary journal mutation is missing its cache name.");

        if (!WireBounds.Fits(header.NamespaceLength + header.KeyLength, FixedPrefixSize, frameLength))
            throw new InvalidDataException("binary journal frame key is truncated.");
    }

    private static void WriteFixedPrefix(Span<byte> destination, JournalRecord record, int nsLen, int keyLen, int payloadLen)
    {
        BinaryPrimitives.WriteUInt64LittleEndian(destination, record.Sequence);
        BinaryPrimitives.WriteInt64LittleEndian(destination[UnixMsOffset..], record.UnixMs);
        destination[OpcodeOffset] = JournalOpcodeWire.ToWireValue(ToOpcode(record));
        BinaryPrimitives.WriteUInt16LittleEndian(destination[NamespaceLengthOffset..], Convert.ToUInt16(nsLen));
        BinaryPrimitives.WriteUInt16LittleEndian(destination[KeyLengthOffset..], Convert.ToUInt16(keyLen));
        BinaryPrimitives.WriteInt32LittleEndian(destination[PayloadLengthOffset..], payloadLen);
    }

    private static int WriteOperationPayload(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context) => record.Operation switch
    {
        JournalOperationKind.IdempotencyOutcome or JournalOperationKind.IdempotencyStarted => EncodeIdempotencyPayload(record, destination, offset, in context),
        JournalOperationKind.Put => WritePutPayload(record, destination, offset, in context),
        JournalOperationKind.Remove => MutationOperationIdCodec.EncodeMutationOperationIdPrefix(
            record.MutationOperationId,
            record.MutationFingerprint,
            in context,
            destination,
            offset),
        JournalOperationKind.AwaitDurabilityCommit or JournalOperationKind.WaitForStartup or JournalOperationKind.SnapshotCut or JournalOperationKind.UnderSnapshotBarrier =>
            throw CreateOperationNotEncodableException(),
        _ => throw CreateOperationNotEncodableException(),
    };

    /// <summary>Encodes a put mutation payload including the optional write-ahead operation-id prefix.</summary>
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

    private static int WritePutPrefix(JournalRecord record, Span<byte> destination, int offset, in EncodeContext context)
    {
        offset = MutationOperationIdCodec.EncodeMutationOperationIdPrefix(record.MutationOperationId, record.MutationFingerprint, in context, destination, offset);
        return record.EvictedKey is { } evictedKey ? WriteStringField(evictedKey, context.EvictedKeyLength, destination, offset) : offset;
    }

    private static int WriteRecordPrefix(JournalRecord record, Span<byte> destination, in EncodeContext context)
    {
        WriteFixedPrefix(destination, record, context.KeyNamespaceLength, context.KeyLength, context.PayloadUtf8Length);
        var offset = FixedPrefixSize;
        offset += Encoding.UTF8.GetBytes(record.Key.Namespace, destination[offset..]);
        return offset + Encoding.UTF8.GetBytes(record.Key.Key, destination[offset..]);
    }

    private static int WriteStringField(string value, int utf8Length, Span<byte> destination, int offset)
    {
        BinaryPrimitives.WriteUInt16LittleEndian(destination[offset..], ushort.CreateTruncating(utf8Length));
        offset += OperationIdLengthPrefixSize;
        return offset + Encoding.UTF8.GetBytes(value, destination[offset..]);
    }

    [Immutable]
    [StructLayout(LayoutKind.Auto)]
    private readonly record struct FrameHeader(ulong Sequence, long UnixMs, JournalOpcode Opcode, int NamespaceLength, int KeyLength, int PayloadLength);

    [Immutable]
    private readonly record struct MutationStamp(string? OperationId, string? Fingerprint, int PrefixLength);

    private static class JournalOpcodeWire
    {
        private const byte IdempotencyOutcomeWire = 3;
        private const byte IdempotencyStartedWire = 6;
        private const byte PutWire = 1;
        private const byte PutWithEvictionAndMutationOpIdWire = 8;
        private const byte PutWithEvictionWire = 7;
        private const byte PutWithMutationOpIdWire = 4;
        private const byte RemoveWire = 2;
        private const byte RemoveWithMutationOpIdWire = 5;

        internal static JournalOpcode FromByte(byte value) => value switch
        {
            PutWire => JournalOpcode.Put,
            RemoveWire => JournalOpcode.Remove,
            IdempotencyOutcomeWire => JournalOpcode.IdempotencyOutcome,
            PutWithMutationOpIdWire => JournalOpcode.PutWithMutationOperationId,
            RemoveWithMutationOpIdWire => JournalOpcode.RemoveWithMutationOperationId,
            IdempotencyStartedWire => JournalOpcode.IdempotencyStarted,
            PutWithEvictionWire => JournalOpcode.PutWithEviction,
            PutWithEvictionAndMutationOpIdWire => JournalOpcode.PutWithEvictionAndMutationOperationId,
            _ => throw new InvalidDataException(UnknownJournalOpcodeMessage),
        };

        internal static byte ToWireValue(JournalOpcode opcode) => opcode switch
        {
            JournalOpcode.Put => PutWire,
            JournalOpcode.Remove => RemoveWire,
            JournalOpcode.IdempotencyOutcome => IdempotencyOutcomeWire,
            JournalOpcode.PutWithMutationOperationId => PutWithMutationOpIdWire,
            JournalOpcode.RemoveWithMutationOperationId => RemoveWithMutationOpIdWire,
            JournalOpcode.IdempotencyStarted => IdempotencyStartedWire,
            JournalOpcode.PutWithEviction => PutWithEvictionWire,
            JournalOpcode.PutWithEvictionAndMutationOperationId => PutWithEvictionAndMutationOpIdWire,
            _ => throw new InvalidDataException(UnknownJournalOpcodeMessage),
        };
    }
}
