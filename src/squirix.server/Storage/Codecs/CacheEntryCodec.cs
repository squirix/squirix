using System;
using System.Buffers.Binary;
using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Codecs;

/// <summary>Binary cache-entry encoding for journal and snapshot payloads.</summary>
internal static partial class CacheEntryCodec
{
    private const byte HasAbsoluteDeadline = 1;
    private const byte HasReplicaOrigin = 2;
    private const byte HasInheritedVersion = 4;
    private const int ReplicaOriginBytes = 16 + sizeof(ulong);
    private const byte False = 0;
    private const int MaxUtf16StringLength = ushort.MaxValue;
    private const byte True = 1;

    internal static int ComputeEncodedLength<T>(NodeCacheEntry<T> entry) =>
        ComputeEncodedLength(entry.ExpiresUtc, entry.Expiration, entry.Tags, ComputeValueLength(entry.Value), entry.ReplicaOrigin.IsKnown, entry.InheritedVersion != null);

    /// <summary>Computes the encoded length of an entry whose value is already measured.</summary>
    /// <param name="expiresUtc">The absolute deadline, or <see langword="null" />.</param>
    /// <param name="expiration">The relative expiration, or <see langword="null" />.</param>
    /// <param name="tags">The entry tags, or <see langword="null" />.</param>
    /// <param name="valueLength">The encoded length of the value.</param>
    /// <param name="hasReplicaOrigin">Whether the entry carries a physical replica origin.</param>
    /// <param name="hasInheritedVersion">Whether the entry preserves a version across a transfer.</param>
    /// <returns>The encoded entry length.</returns>
    internal static int ComputeEncodedLength(DateTime? expiresUtc, TimeSpan? expiration, FrozenDictionary<string, string>? tags, int valueLength, bool hasReplicaOrigin = false, bool hasInheritedVersion = false)
    {
        var length = 1 + 1 + 8;
        length += TagEncoding.ComputeLength(tags);
        length += valueLength + (hasReplicaOrigin ? ReplicaOriginBytes : 0) + (hasInheritedVersion ? ReplicaOriginBytes : 0);
        if (expiresUtc != null)
            length += 8;

        if (expiration != null)
            length += 8;

        return length;
    }

    /// <summary>Computes the encoded length of a normalized value.</summary>
    /// <typeparam name="T">The normalized value type.</typeparam>
    /// <param name="normalizedValue">The normalized value.</param>
    /// <returns>The encoded value length.</returns>
    internal static int ComputeValueLength<T>(T normalizedValue) => typeof(T) == typeof(StoredValue)
        ? CacheEntryValueEncoding.StoredLength(Unsafe.As<T, StoredValue>(ref normalizedValue))
        : CacheEntryValueEncoding.ComputeLength(normalizedValue);

    /// <summary>Writes a normalized value in the entry value encoding.</summary>
    /// <typeparam name="T">The normalized value type.</typeparam>
    /// <param name="normalizedValue">The normalized value.</param>
    /// <param name="destination">The destination, at least <see cref="ComputeValueLength" /> bytes.</param>
    /// <returns>The number of bytes written.</returns>
    internal static int WriteValue<T>(T normalizedValue, Span<byte> destination) => typeof(T) == typeof(StoredValue)
        ? CacheEntryValueEncoding.WriteStored(Unsafe.As<T, StoredValue>(ref normalizedValue), destination)
        : CacheEntryValueEncoding.WriteInternal(normalizedValue, destination);

    /// <summary>Decodes an entry; a valid entry expired by the optional cutoff succeeds with a null entry and its consumed length.</summary>
    /// <typeparam name="T">The requested value type.</typeparam>
    /// <param name="source">The encoded entry bytes.</param>
    /// <param name="entry">The decoded entry, or null for invalid or expired input.</param>
    /// <param name="bytesRead">The length consumed from a valid entry, including one skipped by expiry.</param>
    /// <param name="expiredAsOf">The inclusive expiry cutoff, or null to retain all entries.</param>
    /// <returns>Whether the entry is valid; a valid expired entry is not materialized.</returns>
    internal static bool TryRead<T>(ReadOnlySpan<byte> source, out NodeCacheEntry<T>? entry, out int bytesRead, DateTime? expiredAsOf = null)
    {
        entry = null;
        bytesRead = 0;
        if (!TryReadEnvelope<T>(source, true, out var envelope, expiredAsOf))
            return false;

        if (IsExpired(envelope.ExpiresUtc, expiredAsOf))
        {
            // Expiry skips materialization, not validation of the stored version.
            if (envelope.Version < 1)
                _ = CreateEntry(in envelope);
            bytesRead = envelope.BytesRead;
            return true;
        }

        // bytesRead reports the full envelope consumed so callers can advance snapshot/journal cursors.
        entry = CreateEntry(in envelope);
        bytesRead = envelope.BytesRead;
        return true;
    }

    /// <summary>Checks the stored entry without materializing its value or tags.</summary>
    /// <param name="source">The encoded entry; trailing bytes are accepted as by the decoder.</param>
    /// <returns>Whether the entry decodes.</returns>
    internal static bool IsWellFormed(ReadOnlySpan<byte> source)
    {
        if (!TryReadEnvelope<StoredValue>(source, false, out var envelope))
            return false;

        // Preserve the constructor's version rejection, after the whole entry has decoded.
        if (envelope.Version < 1)
            _ = CreateEntry(in envelope);

        return true;
    }

    internal static void Write<T>(NodeCacheEntry<T> entry, Span<byte> destination)
    {
        if (destination.Length < ComputeEncodedLength(entry))
            throw new ArgumentException("Destination span is too small for the encoded cache entry.", nameof(destination));

        _ = WriteMeasured(entry, destination);
    }

    /// <summary>Writes an entry into a destination the caller already sized with <c language="csharp">ComputeEncodedLength</c>, without measuring the value again.</summary>
    /// <typeparam name="T">The entry value type.</typeparam>
    /// <param name="entry">The entry to write.</param>
    /// <param name="destination">The destination, at least the measured encoded length.</param>
    /// <returns>The number of bytes written.</returns>
    internal static int WriteMeasured<T>(NodeCacheEntry<T> entry, Span<byte> destination)
    {
        var offset = WriteHeader(entry.ExpiresUtc, entry.Expiration, entry.Version, entry.Tags, destination, entry.ReplicaOrigin, entry.InheritedVersion);
        return offset + WriteValue(entry.Value, destination[offset..]);
    }

    /// <summary>Writes entry metadata and returns the offset reserved for its value.</summary>
    /// <param name="expiresUtcValue">The absolute deadline, or null.</param>
    /// <param name="expirationValue">The relative expiration, or null.</param>
    /// <param name="version">The entry version.</param>
    /// <param name="tags">The entry tags, or null.</param>
    /// <param name="destination">The sized destination for the entry.</param>
    /// <param name="origin">The physical replica origin, when known.</param>
    /// <param name="inheritedVersion">The version inherited from a prior physical owner, if any.</param>
    /// <returns>The first byte of the encoded value.</returns>
    internal static int WriteHeader(DateTime? expiresUtcValue, TimeSpan? expirationValue, long version, FrozenDictionary<string, string>? tags, Span<byte> destination, in ReplicaEntryOrigin origin = default, ReplicaEntryVersion? inheritedVersion = null)
    {
        var offset = 1;
        destination[0] = origin.IsKnown ? HasReplicaOrigin : False;
        if (inheritedVersion != null)
            destination[0] |= HasInheritedVersion;
        if (expiresUtcValue is { } expiresUtc)
        {
            destination[0] |= HasAbsoluteDeadline;
            BinaryPrimitives.WriteInt64LittleEndian(destination[offset..], new DateTimeOffset(expiresUtc.ToUniversalTime()).ToUnixTimeMilliseconds());
            offset += 8;
        }

        if (expirationValue is { } expiration)
        {
            destination[offset++] = 1;
            BinaryPrimitives.WriteInt64LittleEndian(destination[offset..], expiration.Ticks);
            offset += 8;
        }
        else
        {
            destination[offset++] = 0;
        }

        BinaryPrimitives.WriteInt64LittleEndian(destination[offset..], version);
        offset += 8;
        if (origin.IsKnown)
            WriteOrigin(destination, ref offset, in origin);

        if (inheritedVersion is { Origin: var versionAtSource })
            WriteOrigin(destination, ref offset, in versionAtSource);

        offset += TagEncoding.WriteTag(tags, destination[offset..]);
        return offset;
    }

    private static void WriteOrigin(Span<byte> destination, ref int offset, in ReplicaEntryOrigin origin)
    {
        _ = origin.Group.TryWriteBytes(destination[offset..]);
        BinaryPrimitives.WriteUInt64LittleEndian(destination[(offset + 16)..], origin.Index);
        offset += ReplicaOriginBytes;
    }

    private static bool IsExpired(DateTime? expiresUtc, DateTime? expiredAsOf) =>
        expiredAsOf is { } cutoff && expiresUtc is { } expires && expires.ToUniversalTime() <= cutoff;

    private static NodeCacheEntry<T> CreateEntry<T>(in ReadEnvelope<T> e) => new(e.Value, e.Version, e.ExpiresUtc, e.Expiration, e.Tags) { ReplicaOrigin = e.Origin, InheritedVersion = e.InheritedVersion };

    private static bool TryReadEnvelope<T>(ReadOnlySpan<byte> source, bool materialize, out ReadEnvelope<T> envelope, DateTime? expiredAsOf = null)
    {
        envelope = default;
        if (source.Length < 1 + 1 + 8)
            return false;

        var offset = 0;
        if (!TryReadExpirationFields(source, ref offset, out var expiresUtc, out var expiration))
            return false;

        if (!TryReadVersion(source, ref offset, out var version))
            return false;

        if (!TryReadOrigin(source, ref offset, HasReplicaOrigin, out var origin) ||
            !TryReadOrigin(source, ref offset, HasInheritedVersion, out var inherited) ||
            ((source[0] & HasInheritedVersion) != 0 && !origin.IsKnown))
            return false;

        if (!TryReadTagsAndValue<T>(source, ref offset, materialize && !IsExpired(expiresUtc, expiredAsOf), out var tags, out var value))
            return false;

        envelope = new ReadEnvelope<T>(expiresUtc, expiration, version, tags, value, offset) { Origin = origin, InheritedVersion = materialize && (source[0] & HasInheritedVersion) != 0 ? new ReplicaEntryVersion(inherited) : null };
        return true;
    }

    private static bool TryReadExpirationFields(ReadOnlySpan<byte> source, ref int offset, out DateTime? expiresUtc, out TimeSpan? expiration)
    {
        expiresUtc = null;
        expiration = null;

        // The first byte holds the absolute deadline and replica origin flags.
        var flags = source[offset++];
        if ((flags & ~(HasAbsoluteDeadline | HasReplicaOrigin | HasInheritedVersion)) != 0)
            return false;
        if ((flags & HasAbsoluteDeadline) != 0)
        {
            if (source.Length < offset + 8)
                return false;

            if (!WireBounds.TryUtcFromUnixMilliseconds(BinaryPrimitives.ReadInt64LittleEndian(source[offset..]), out var absolute))
                return false;

            expiresUtc = absolute;
            offset += 8;
        }

        if (source.Length <= offset)
            return false;
        if (source[offset++] == 0)
            return true;
        if (source.Length < offset + 8)
            return false;

        expiration = TimeSpan.FromTicks(BinaryPrimitives.ReadInt64LittleEndian(source[offset..]));
        offset += 8;

        return true;
    }

    private static bool TryReadOrigin(ReadOnlySpan<byte> source, ref int offset, byte flag, out ReplicaEntryOrigin origin)
    {
        origin = default;
        if ((source[0] & flag) == 0)
            return true;
        if (source.Length - offset < ReplicaOriginBytes)
            return false;

        origin = new ReplicaEntryOrigin(new Guid(source.Slice(offset, 16)), BinaryPrimitives.ReadUInt64LittleEndian(source[(offset + 16)..]));
        offset += ReplicaOriginBytes;
        return origin.IsKnown || (flag == HasInheritedVersion && origin == default);
    }

    private static bool TryReadTagsAndValue<T>(ReadOnlySpan<byte> source, ref int offset, bool materialize, out FrozenDictionary<string, string>? tags, out T? value)
    {
        tags = null;
        value = default;

        // Tags and value are length-prefixed sections; both must parse before coercion to T.
        if (!TagEncoding.TryReadTag(source[offset..], materialize, out tags, out var tagsBytes))
            return false;

        offset += tagsBytes;
        if (!CacheEntryValueEncoding.TryReadValue<T>(source[offset..], materialize, out value, out var valueBytes))
            return false;

        offset += valueBytes;
        return true;
    }

    private static bool TryReadVersion(ReadOnlySpan<byte> source, ref int offset, out long version)
    {
        version = 0;
        if (source.Length < offset + 8)
            return false;

        version = BinaryPrimitives.ReadInt64LittleEndian(source[offset..]);
        offset += 8;
        return true;
    }

    [Immutable]
    private readonly record struct ReadEnvelope<T>
    {
        internal ReadEnvelope(DateTime? expiresUtc, TimeSpan? expiration, long version, FrozenDictionary<string, string>? tags, T? value, int bytesRead)
        {
            ExpiresUtc = expiresUtc;
            Expiration = expiration;
            Version = version;
            Tags = tags;
            Value = value;
            BytesRead = bytesRead;
        }

        internal int BytesRead { get; }

        internal TimeSpan? Expiration { get; }

        internal DateTime? ExpiresUtc { get; }

        internal FrozenDictionary<string, string>? Tags { get; }

        internal T? Value { get; }

        internal long Version { get; }
        internal ReplicaEntryOrigin Origin { get; init; }
        internal ReplicaEntryVersion? InheritedVersion { get; init; }
    }
}
