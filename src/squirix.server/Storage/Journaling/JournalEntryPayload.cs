using System;
using Squirix.Server.Core;
using Squirix.Server.Storage.Codecs;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Sync encode/decode of journal Put payloads via <see cref="CacheEntryCodec" />.</summary>
internal static class JournalEntryPayload
{
    /// <summary>Encodes a measured entry directly into an independently owned buffer.</summary>
    /// <param name="prepared">The normalized entry and its measured encoded length.</param>
    /// <returns>The owned payload, without an intermediate pooled buffer.</returns>
    /// <exception cref="InvalidOperationException">The entry does not encode to its measured length.</exception>
    internal static byte[] EncodeOwned(in PreparedJournalEntryBase prepared)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(prepared.EncodedLength);
        WritePrepared(in prepared, bytes);
        return bytes;
    }

    /// <summary>Checks an encoded entry without materializing its value or tags.</summary>
    /// <param name="source">The entry payload.</param>
    /// <returns>Whether the payload decodes.</returns>
    internal static bool IsWellFormed(ReadOnlySpan<byte> source) => CacheEntryCodec.IsWellFormed(source);

    internal static PreparedJournalEntryBase PrepareEncode<T>(NodeCacheEntry<T> entry) => PreparedJournalEntryBase.From(entry);

    internal static PreparedJournalEntryBase PrepareEncode<T>(NodeCacheEntry<T> entry, int encodedLength) => PreparedJournalEntryBase.From(entry, encodedLength);

    /// <summary>Normalizes a value and prepares its immutable or snapshotted representation.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="value">The value to prepare.</param>
    /// <returns>The prepared value; the caller disposes it.</returns>
    internal static PreparedJournalValue PrepareValue<T>(T? value) => value is StoredValue stored
        ? PreparedJournalValue.FromStored(in stored)
        : PreparedJournalValue.Create(NodeCacheEntry<T>.NormalizeValue(value));

    /// <summary>Decodes a journal entry payload and reports how many bytes it spans.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="source">The payload.</param>
    /// <param name="entry">The decoded entry.</param>
    /// <param name="bytesRead">The number of bytes the entry spans.</param>
    /// <param name="ownedFrame">A dedicated frame detached from the reader, if available.</param>
    /// <returns><see langword="true" /> when the payload decodes.</returns>
    internal static bool TryDecode<T>(ReadOnlySpan<byte> source, out NodeCacheEntry<T>? entry, out int bytesRead, byte[]? ownedFrame = null)
    {
        if (CacheEntryCodec.TryRead(source, out entry, out bytesRead, ownedFrame: ownedFrame))
            return true;
        entry = null;
        return false;
    }

    /// <summary>Decodes a payload whose absolute deadline travels apart from it and reports the journal-encoded length of the entry that results.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="source">The payload; any deadline it holds is replaced.</param>
    /// <param name="expiresUtcTicks">The absolute deadline in UTC ticks, or zero for none.</param>
    /// <param name="entry">The decoded entry carrying <paramref name="expiresUtcTicks" /> and no relative expiration.</param>
    /// <param name="encodedLength">
    /// The journal-encoded length of <paramref name="entry" /> derived from the payload bytes, or <see langword="null" /> when the payload holds
    /// bytes past the entry and the length is not derived. Encoding treats it as a hint and measures when the entry does not fit it.
    /// </param>
    /// <returns><see langword="true" /> when the payload decodes.</returns>
    internal static bool TryDecodeWithDeadline<T>(ReadOnlySpan<byte> source, long expiresUtcTicks, out NodeCacheEntry<T>? entry, out int? encodedLength)
    {
        entry = null;
        encodedLength = null;
        if (!TryDecode<T>(source, out var decoded, out var bytesRead) || decoded == null)
            return false;

        DateTime? expiresUtc = expiresUtcTicks == 0 ? null : new DateTime(expiresUtcTicks, DateTimeKind.Utc);
        entry = decoded.ExpiresUtc == expiresUtc && decoded.Expiration == null
            ? decoded
            : new NodeCacheEntry<T>(decoded.Value, decoded.Version, expiresUtc, null, decoded.Tags) { ReplicaOrigin = decoded.ReplicaOrigin, InheritedVersion = decoded.InheritedVersion };
        if (bytesRead != source.Length)
            return true;

        var decodedDeadlines = CacheEntryCodec.ComputeEncodedLength(decoded.ExpiresUtc, decoded.Expiration, null, 0);
        encodedLength = bytesRead - decodedDeadlines + CacheEntryCodec.ComputeEncodedLength(expiresUtc, null, null, 0);
        return true;
    }

    /// <summary>Writes a measured journal entry into its exact slot in the destination record.</summary>
    /// <param name="prepared">The measured entry.</param>
    /// <param name="destination">The slice reserved for the entry bytes.</param>
    /// <exception cref="InvalidOperationException">The encoded length differs from the destination length.</exception>
    internal static void WritePrepared(in PreparedJournalEntryBase prepared, Span<byte> destination)
    {
        if (prepared.WriteTo(destination) != destination.Length)
            throw new InvalidOperationException("The journal entry encoded to a length other than the measured one.");
    }
}
