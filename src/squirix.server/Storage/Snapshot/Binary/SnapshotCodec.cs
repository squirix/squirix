using System;
using System.Buffers.Binary;
using System.IO;
using System.Text;
using Squirix.Server.Core;
using Squirix.Server.Storage.Codecs;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

/// <summary>
/// Encodes and decodes binary snapshot files; on-disk layout is documented in
/// <see href="https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/snapshot-format.md">the snapshot format guide</see>. The file length is bounded
/// only by the file system; a single record body is bounded by <see cref="MaxRecordBodyLength" />.
/// </summary>
internal static class SnapshotCodec
{
    internal const int FileFooterSize = 4;

    internal const int FileHeaderSize = 5;

    /// <summary>Maximum accepted snapshot record body length; prevents a corrupt record header from allocating multiple GB for the scratch buffer.</summary>
    internal const int MaxRecordBodyLength = 1024 * 1024 * 1024;

    internal const int RecordFooterSize = 4;

    internal const int RecordHeaderSize = 5;

    internal const byte Version = 4;

    /// <summary>Byte size of the UInt16 length prefix framing every UTF-8 string in the snapshot format.</summary>
    private const int Utf8LengthPrefixSize = sizeof(ushort);

    private static ReadOnlySpan<byte> Magic => "SQSS"u8;

    internal static int ComputeEntryBodyLength<T>(CacheKey key, NodeCacheEntry<T> entry)
    {
        var namespaceBytes = Encoding.UTF8.GetByteCount(key.Namespace);
        var keyBytes = Encoding.UTF8.GetByteCount(key.Key);
        var oversizedKey = namespaceBytes > ushort.MaxValue || keyBytes > ushort.MaxValue;

        // Each string is stored as a UInt16 length prefix followed by its UTF-8 bytes.
        var section = Utf8LengthPrefixSize + namespaceBytes;
        var keySection = Utf8LengthPrefixSize + keyBytes;
        const string message = "Snapshot key or namespace exceeds maximum encoded length.";
        return oversizedKey ? throw new InvalidDataException(message) : section + keySection + CacheEntryCodec.ComputeEncodedLength(entry);
    }

    internal static int ComputeRecordLength(int bodyLength) => RecordHeaderSize + bodyLength + RecordFooterSize;

    /// <summary>Writes the record header and checksum around a body already encoded at <see cref="RecordHeaderSize" />.</summary>
    /// <param name="record">The whole record span, sized by <see cref="ComputeRecordLength" />.</param>
    /// <param name="kind">The record kind.</param>
    /// <exception cref="InvalidDataException">Thrown when the body exceeds <see cref="MaxRecordBodyLength" />.</exception>
    internal static void SealRecord(Span<byte> record, RecordKind kind)
    {
        var bodyLength = record.Length - RecordHeaderSize - RecordFooterSize;
        if (bodyLength > MaxRecordBodyLength)
            throw new InvalidDataException("Snapshot record body exceeds the maximum allowed length and cannot be restored on read.");

        record[0] = RecordKindWireValue(kind);
        BinaryPrimitives.WriteUInt32LittleEndian(record[1..], uint.CreateTruncating(bodyLength));
        var crc = Crc32C.Compute(record.Slice(RecordHeaderSize, bodyLength));
        BinaryPrimitives.WriteUInt32LittleEndian(record[(RecordHeaderSize + bodyLength)..], crc);
    }

    /// <summary>Decodes the key and entry body; a valid expired entry succeeds with a null entry when a cutoff is supplied.</summary>
    /// <typeparam name="T">The requested cache value type.</typeparam>
    /// <param name="body">The snapshot entry record body.</param>
    /// <param name="key">The decoded key.</param>
    /// <param name="entry">The decoded entry, or null for invalid or expired input.</param>
    /// <param name="encodedLength">The exact entry length when the body holds no trailing bytes.</param>
    /// <param name="expiredAsOf">The inclusive expiry cutoff, or null to retain all entries.</param>
    /// <param name="ownedFrame">A dedicated partition row that can outlive the reader.</param>
    /// <exception cref="InvalidDataException">The entry is valid but its value cannot be read as the requested type.</exception>
    /// <returns>Whether the body is valid; a valid expired entry is not materialized.</returns>
    internal static bool TryReadEntryBody<T>(
        ReadOnlySpan<byte> body, out CacheKey key, out NodeCacheEntry<T>? entry, out int? encodedLength, DateTime? expiredAsOf = null, byte[]? ownedFrame = null)
    {
        key = default;
        entry = null;
        encodedLength = null;
        if (!TryReadUtf8Prefixed(body, out var cacheNamespace, out var namespaceBytes) || cacheNamespace.Length == 0)
            return false;

        if (!TryReadUtf8Prefixed(body[namespaceBytes..], out var cacheKey, out var keyBytes))
            return false;

        var entryBytes = body[(namespaceBytes + keyBytes)..];
        if (!CacheEntryCodec.TryRead<T>(entryBytes, out var parsedEntry, out var bytesRead, expiredAsOf, ownedFrame))
        {
            // Distinguish a valid entry of a different type from a corrupt record.
            return typeof(T) != typeof(object) && CacheEntryCodec.IsWellFormed(entryBytes)
                ? throw new InvalidDataException("Binary snapshot entry payload could not be read.")
                : false;
        }

        key = new CacheKey(cacheNamespace, cacheKey);
        entry = parsedEntry;
        encodedLength = bytesRead == entryBytes.Length ? bytesRead : null;
        return true;
    }

    internal static bool TryReadRecord(ReadOnlySpan<byte> source, out RecordKind kind, out ReadOnlySpan<byte> body)
    {
        kind = default;
        body = default;
        if (source.Length < RecordHeaderSize + RecordFooterSize)
            return false;

        kind = ParseRecordKind(source[0]);

        var bodyLength = BinaryPrimitives.ReadUInt32LittleEndian(source[1..]);
        if (bodyLength > MaxRecordBodyLength)
            return false;

        var bodyLengthInt = int.CreateChecked(bodyLength);
        var total = RecordHeaderSize + bodyLengthInt + RecordFooterSize;
        if (source.Length < total)
            return false;

        body = source.Slice(RecordHeaderSize, bodyLengthInt);
        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(source[(RecordHeaderSize + bodyLengthInt)..]);
        return Crc32C.Compute(body) == expectedCrc ? true : throw new InvalidDataException("Binary snapshot record CRC mismatch.");
    }

    internal static void ValidateFileFooter(ReadOnlySpan<byte> fileBytes, uint crc)
    {
        if (fileBytes.Length < FileFooterSize)
            throw new InvalidDataException("Binary snapshot footer is truncated.");

        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(fileBytes[^FileFooterSize..]);
        if (crc != expectedCrc)
            throw new InvalidDataException("Binary snapshot file CRC mismatch.");
    }

    internal static void ValidateFileHeader(ReadOnlySpan<byte> source)
    {
        if (source.Length < FileHeaderSize)
            throw new InvalidDataException("Binary snapshot header is truncated.");

        if (!source[..Magic.Length].SequenceEqual(Magic))
            throw new InvalidDataException("Binary snapshot magic is invalid.");

        if (source[Magic.Length] != Version)
            throw new UnsupportedSnapshotVersionException($"Unsupported binary snapshot version: {source[Magic.Length]}; only version {Version} is supported.");
    }

    /// <summary>Encodes an entry body into a destination sized from <see cref="ComputeEntryBodyLength" />, without measuring the entry again.</summary>
    /// <typeparam name="T">The entry value type.</typeparam>
    /// <param name="key">The entry key.</param>
    /// <param name="entry">The entry to encode.</param>
    /// <param name="destination">The span receiving exactly the computed body length.</param>
    /// <exception cref="InvalidOperationException">The body does not encode to its measured length.</exception>
    internal static void WriteEntryBody<T>(CacheKey key, NodeCacheEntry<T> entry, Span<byte> destination)
    {
        var offset = 0;
        offset += WriteUtf8Prefixed(key.Namespace, destination[offset..]);
        offset += WriteUtf8Prefixed(key.Key, destination[offset..]);
        offset += CacheEntryCodec.WriteMeasured(entry, destination[offset..]);
        if (offset != destination.Length)
            throw new InvalidOperationException("The snapshot entry encoded to a length other than the measured one.");
    }

    internal static void WriteFileHeader(Span<byte> destination)
    {
        if (destination.Length < FileHeaderSize)
            throw new ArgumentException("Destination span is too small for the file header.", nameof(destination));

        Magic.CopyTo(destination);
        destination[Magic.Length] = Version;
    }

    internal static int WriteUtf8Prefixed(string text, Span<byte> destination)
    {
        var byteCount = Encoding.UTF8.GetByteCount(text);
        if (byteCount > ushort.MaxValue)
            throw new InvalidDataException("Snapshot string exceeds maximum encoded length.");

        BinaryPrimitives.WriteUInt16LittleEndian(destination, ushort.CreateTruncating(byteCount));
        _ = Encoding.UTF8.GetBytes(text, destination[2..]);
        return 2 + byteCount;
    }

    private static RecordKind ParseRecordKind(byte wireValue) => wireValue switch
    {
        1 => RecordKind.Entry,
        2 => RecordKind.Idempotency,
        _ => throw new InvalidDataException($"Unsupported binary snapshot record kind: {wireValue}."),
    };

    private static byte RecordKindWireValue(RecordKind kind) => kind switch
    {
        RecordKind.Entry => 1,
        RecordKind.Idempotency => 2,
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    private static bool TryReadUtf8Prefixed(ReadOnlySpan<byte> source, out string text, out int bytesRead)
    {
        text = string.Empty;
        bytesRead = 0;
        if (source.Length < 2)
            return false;

        var length = BinaryPrimitives.ReadUInt16LittleEndian(source);
        bytesRead = 2 + length;
        if (!WireBounds.Fits(length, 2, source.Length))
            return false;

        text = Encoding.UTF8.GetString(source.Slice(2, length));
        return true;
    }
}
