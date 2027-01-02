using System;
using System.Collections.Frozen;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Codecs;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Journal put payload materialized once for sizing and encode.</summary>
[Immutable]
internal abstract class PreparedJournalEntryBase : IJournalEntryWriter
{
    private readonly bool _hasLengthHint;

    private PreparedJournalEntryBase(int encodedLength, bool hasLengthHint = false)
    {
        EncodedLength = encodedLength;
        _hasLengthHint = hasLengthHint;
    }

    internal int EncodedLength { get; }

    int IJournalEntryWriter.GetEncodedLength() => _hasLengthHint ? Measure() : EncodedLength;

    int IJournalEntryWriter.WriteTo(Span<byte> destination) => WriteTo(destination);

    /// <summary>Prepares the deadline-free replica payload.</summary>
    /// <param name="value">The requested value.</param>
    /// <param name="version">The entry version.</param>
    /// <param name="tags">The entry tags.</param>
    /// <returns>The measured entry for the mutation payload.</returns>
    internal static PreparedJournalEntryBase ForReplicaUpsert(in StoredValue value, long version, FrozenDictionary<string, string>? tags)
    {
        EntryTagsGuard.EnsureWithinLimits(tags);
        return From(new NodeCacheEntry<StoredValue>(value, version, tags: tags));
    }

    internal static PreparedJournalEntryBase From<T>(NodeCacheEntry<T> entry) => Prepare(entry, null);

    /// <summary>Prepares an entry whose journal-encoded length the caller already knows, without measuring the value again.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="entry">The entry to prepare; it carries an absolute deadline or none.</param>
    /// <param name="encodedLength">The encoded length of <paramref name="entry" />, as <see cref="From{T}(NodeCacheEntry{T})" /> would measure it.</param>
    /// <returns>The prepared entry.</returns>
    /// <exception cref="InvalidOperationException">The entry has a relative expiration.</exception>
    internal static PreparedJournalEntryBase From<T>(NodeCacheEntry<T> entry, int encodedLength) => Prepare(entry, encodedLength);

    /// <summary>Measures the encoded length the journal frame of <paramref name="entry" /> will have, before its expiration is resolved.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="entry">The entry to measure.</param>
    /// <returns>The encoded length.</returns>
    internal static int MeasureEncodedLength<T>(NodeCacheEntry<T> entry) => CacheEntryCodec.ComputeEncodedLength(
        JournalEntryExpirationMaterializer.ForJournalSizing(entry.ExpiresUtc, entry.Expiration),
        null,
        entry.Tags,
        entry is NodeCacheEntry<StoredValue> stored ? CacheEntryCodec.ComputeValueLength(stored.Value) : CacheEntryCodec.ComputeValueLength(entry.Normalize()),
        entry.ReplicaOrigin.IsKnown,
        entry.InheritedVersion != null);

    internal static PreparedJournalEntryBase WithValue<T>(NodeCacheEntry<T> entry, PreparedJournalValue value)
    {
        if (entry.Expiration != null)
            throw new InvalidOperationException("A journal entry assembled around a prepared value must carry an absolute deadline, not a relative expiration.");

        var length = CacheEntryCodec.ComputeEncodedLength(entry.ExpiresUtc, null, entry.Tags, value.EncodedLength, entry.ReplicaOrigin.IsKnown, entry.InheritedVersion != null);
        return new AssembledPayload<T>(entry, value, length);
    }

    internal abstract int Measure();

    internal abstract int WriteTo(Span<byte> destination);

    private static ReadOnlyMemory<byte> GetTail(in StoredValue value)
    {
        // A page slice may be reused while a published block is still waiting for the writer.
        var owned = !value.IsPageSlice && value.Kind is StoredValueKind.Binary or StoredValueKind.Json or StoredValueKind.Text;
        return owned ? value.Memory : default;
    }

    private static int WritePrefix<T>(NodeCacheEntry<T> entry, StoredValueKind kind, int length, Span<byte> destination)
    {
        var offset = CacheEntryCodec.WriteHeader(entry.ExpiresUtc, null, entry.Version, entry.Tags, destination, entry.ReplicaOrigin, entry.InheritedVersion);
        return offset + CacheEntryCodec.WriteStoredPrefix(kind, length, destination[offset..]);
    }

    private static PreparedJournalEntryBase Prepare<T>(NodeCacheEntry<T> entry, int? encodedLength)
    {
        var expires = JournalEntryExpirationMaterializer.ForJournalWrite(entry.ExpiresUtc, entry.Expiration);
        if (entry is NodeCacheEntry<StoredValue> stored)
            return new StoredPayload(stored, encodedLength);

        var value = entry.Normalize();
        var valueLength = CacheEntryCodec.ComputeValueLength(value);
        var length = CacheEntryCodec.ComputeEncodedLength(expires, null, entry.Tags, valueLength, entry.ReplicaOrigin.IsKnown, entry.InheritedVersion != null);
        var bytes = GC.AllocateUninitializedArray<byte>(length);
        var offset = CacheEntryCodec.WriteHeader(expires, null, entry.Version, entry.Tags, bytes, entry.ReplicaOrigin, entry.InheritedVersion);
        _ = CacheEntryCodec.WriteValue(value, bytes.AsSpan(offset));
        return new EncodedPayload(bytes, encodedLength);
    }

    [Immutable]
    private sealed class AssembledPayload<T> : PreparedJournalEntryBase, ISegmentedJournalEntryWriter
    {
        private readonly NodeCacheEntry<T> _entry;
        private readonly PreparedJournalValue _value;

        internal AssembledPayload(NodeCacheEntry<T> entry, PreparedJournalValue value, int length)
            : base(length)
        {
            _entry = entry;
            _value = value;
        }

        ReadOnlyMemory<byte> ISegmentedJournalEntryWriter.ImmutableTail => _value.Json?.Bytes ?? GetTail(_value.Stored);

        int ISegmentedJournalEntryWriter.WritePrefix(Span<byte> destination) => _value.Json is { } json
            ? WritePrefix(_entry, StoredValueKind.Json, json.Length, destination)
            : WritePrefix(_entry, _value.Stored.Kind, _value.Stored.Memory.Length, destination);

        internal override int Measure() => EncodedLength;

        internal override int WriteTo(Span<byte> destination)
        {
            var offset = CacheEntryCodec.WriteHeader(_entry.ExpiresUtc, null, _entry.Version, _entry.Tags, destination, _entry.ReplicaOrigin, _entry.InheritedVersion);
            _value.WriteTo(destination.Slice(offset, _value.EncodedLength));
            return offset + _value.EncodedLength;
        }
    }

    [Immutable]
    private sealed class EncodedPayload : PreparedJournalEntryBase, ISegmentedJournalEntryWriter
    {
        private readonly byte[] _bytes;

        internal EncodedPayload(byte[] bytes, int? encodedLength)
            : base(encodedLength ?? bytes.Length, encodedLength != null)
        {
            _bytes = bytes;
        }

        ReadOnlyMemory<byte> ISegmentedJournalEntryWriter.ImmutableTail => _bytes;

        int ISegmentedJournalEntryWriter.WritePrefix(Span<byte> destination) => 0;

        internal override int Measure() => _bytes.Length;

        internal override int WriteTo(Span<byte> destination)
        {
            _bytes.CopyTo(destination);
            return _bytes.Length;
        }
    }

    [Immutable]
    private sealed class StoredPayload : PreparedJournalEntryBase, ISegmentedJournalEntryWriter
    {
        private readonly NodeCacheEntry<StoredValue> _entry;

        internal StoredPayload(NodeCacheEntry<StoredValue> entry, int? encodedLength)
            : base(encodedLength ?? CacheEntryCodec.ComputeEncodedLength(entry), encodedLength != null)
        {
            _entry = entry;
        }

        ReadOnlyMemory<byte> ISegmentedJournalEntryWriter.ImmutableTail => GetTail(_entry.Value);

        int ISegmentedJournalEntryWriter.WritePrefix(Span<byte> destination) => WritePrefix(_entry, _entry.Value.Kind, _entry.Value.Memory.Length, destination);

        internal override int Measure() => CacheEntryCodec.ComputeEncodedLength(_entry);

        internal override int WriteTo(Span<byte> destination) => CacheEntryCodec.WriteMeasured(_entry, destination);
    }
}
