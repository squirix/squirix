using System;
using System.Collections.Frozen;
using System.Text;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Cache;

/// <summary>Bounded deterministic entry-size approximation for memory accounting (v0.7.x). Not an exact CLR heap measurement.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal sealed class EntrySizeEstimator<T> : IEntrySizeEstimator<T>
{
    /// <summary>The width the entry codec stores every integer (as an Int64) and every floating-point number (as a Double) at.</summary>
    private const int EncodedNumberBytes = sizeof(long);

    /// <summary>The existing admission budget: a 104-byte store node, two eight-byte bucket slots, and 16 bytes of headroom on x64.</summary>
    private const int FixedPerEntryOverheadBytes = 136;

    /// <summary>Conservative fallback when no cheap payload size is derived for typed values.</summary>
    private const int UnknownTypedPayloadFallbackBytes = 128;

    private readonly int _overhead;

    internal EntrySizeEstimator()
    {
    }

    private EntrySizeEstimator(int overhead)
    {
        _overhead = overhead;
    }

    /// <inheritdoc />
    public long EstimateBytes(SlotKey key, SlotEntry<T> entry, bool payloadIsCounter) => EstimateBytes(
        key,
        entry.Value,
        entry.Version,
        entry.ExpiresUtc,
        entry.Expiration,
        entry.Tags,
        payloadIsCounter);

    /// <inheritdoc />
    public long EstimateBytes(SlotKey key, T? value, long version, DateTime? expiresUtc, TimeSpan? expiration, FrozenDictionary<string, string>? tags, bool payloadIsCounter) =>
        _overhead + EstimateWithPayload(key, expiresUtc, expiration, tags, payloadIsCounter ? sizeof(long) : EstimateTypedPayloadBytes(value));

    /// <inheritdoc />
    /// <remarks>Typed estimates derive from the value, so the known length is not used.</remarks>
    public long EstimateBytesForEncodedLength(SlotKey key, SlotEntry<T> entry, int knownEncodedLength) => EstimateBytes(key, entry, false);

    /// <inheritdoc />
    public long EstimateBytesForEncodedLength(
        SlotKey key,
        T? value,
        long version,
        DateTime? expiresUtc,
        TimeSpan? expiration,
        FrozenDictionary<string, string>? tags,
        int knownEncodedLength) => EstimateBytes(key, value, version, expiresUtc, expiration, tags, false);

    /// <inheritdoc />
    public long EstimateBytesForMeasuredValue(SlotKey key, SlotEntry<T> entry, long measuredValue) => EstimateBytesForMeasuredValue(
        key,
        entry.Value,
        entry.Version,
        entry.ExpiresUtc,
        entry.Expiration,
        entry.Tags,
        measuredValue);

    /// <inheritdoc />
    public long EstimateBytesForMeasuredValue(
        SlotKey key,
        T? value,
        long version,
        DateTime? expiresUtc,
        TimeSpan? expiration,
        FrozenDictionary<string, string>? tags,
        long measuredValue) => _overhead + EstimateWithPayload(key, expiresUtc, expiration, tags, measuredValue);

    /// <inheritdoc />
    public bool HasUnknownPayloadMagnitude(SlotEntry<T> entry, bool isCounter) => !isCounter && IsUnknownTypedPayloadEstimate(entry.Value);

    /// <inheritdoc />
    public long MeasureValue(T? value) => EstimateTypedPayloadBytes(value);

    /// <summary>Gets the additional index bytes when an entry gains an absolute deadline.</summary>
    /// <param name="entry">The stored entry.</param>
    /// <returns>The additional index bytes.</returns>
    internal static long DeadlineIndexGrowthOf(SlotEntry<T> entry) => EntryDeadlineSize.IndexBytes - DeadlineIndexBytesOf(entry.ExpiresUtc, entry.Expiration);

    /// <summary>Includes the resident policy metadata in estimates used by admission and the physical store.</summary>
    /// <param name="estimator">Base entry-size estimator.</param>
    /// <param name="options">Eviction configuration.</param>
    /// <returns>The estimator appropriate for this cache.</returns>
    internal static IEntrySizeEstimator<T> ForEviction(IEntrySizeEstimator<T> estimator, AdmissionBounds options)
    {
        if (!options.Enabled || estimator is BoundedEstimator)
            return estimator;

        var overhead = options.Policy == ReplacementPolicy.Lru ? 52 : 40;
        if (estimator is EntrySizeEstimator<T> builtIn)
            return builtIn._overhead == 0 ? new EntrySizeEstimator<T>(overhead) : estimator;

        return new BoundedEstimator(estimator, overhead);
    }

    /// <summary>Gets the bytes the deadline index adds for an entry with the given deadlines.</summary>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <returns>The deadline index share for an entry with a deadline; otherwise zero.</returns>
    private static long DeadlineIndexBytesOf(DateTime? expiresUtc, TimeSpan? expiration) => HasDeadline(expiresUtc, expiration) ? EntryDeadlineSize.IndexBytes : 0;

    private static long EstimateNumericOrFallbackBytes(T? value) => value switch
    {
        // The entry codec returns every number at its stored width after a restart or a replicated apply, so each counts at that width.
        sbyte or byte => EncodedNumberBytes,
        short or ushort => EncodedNumberBytes,
        int or uint or float => EncodedNumberBytes,
        long or ulong or double => EncodedNumberBytes,
        _ => UnknownTypedPayloadFallbackBytes,
    };

    private static long EstimateTagsBytes(FrozenDictionary<string, string>? tags)
    {
        if (tags == null || tags.Count == 0)
            return 0;

        long sum = 0;
        foreach (var pair in tags)
        {
            sum += Encoding.UTF8.GetByteCount(pair.Key);
            sum += Encoding.UTF8.GetByteCount(pair.Value);
        }

        return sum;
    }

    private static long EstimateTypedPayloadBytes(T? value)
    {
        // A dedicated null arm detects actual null presence for unconstrained T; comparing against
        // default(T) would also zero-size valid payloads such as 0 or default-valued structs.
        // Numeric arms live in EstimateNumericOrFallbackBytes so this dispatch stays small.
        return value switch
        {
            null => 0,
            SlotValue stored => stored.EstimatedPayloadBytes,
            string s => long.CreateChecked(s.Length) * sizeof(char),
            byte[] bytes => bytes.LongLength,
            bool => sizeof(bool),
            char => sizeof(char),
            decimal => sizeof(decimal),
            _ => EstimateNumericOrFallbackBytes(value),
        };
    }

    private static long EstimateWithPayload(SlotKey key, DateTime? expiresUtc, TimeSpan? expiration, FrozenDictionary<string, string>? tags, long payloadBytes)
    {
        long n = FixedPerEntryOverheadBytes;
        n += Encoding.UTF8.GetByteCount(key.Namespace);
        n += Encoding.UTF8.GetByteCount(key.Key);
        n += DeadlineIndexBytesOf(expiresUtc, expiration);
        n += EstimateTagsBytes(tags);
        n += payloadBytes;
        return n;
    }

    /// <summary>Tells whether the entry is stored with a deadline.</summary>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <returns><see langword="true" /> for an absolute deadline or a relative expiration, which becomes a stored deadline when the entry is written.</returns>
    private static bool HasDeadline(DateTime? expiresUtc, TimeSpan? expiration) => expiresUtc != null || expiration != null;

    /// <summary>Returns whether the typed payload maps to the estimator's conservative unknown bucket (non-counter path).</summary>
    /// <param name="value">The value carried by a cache entry.</param>
    /// <returns><see langword="true" /> when the estimator would use an unknown typed payload fallback.</returns>
    private static bool IsUnknownTypedPayloadEstimate(T? value)
    {
        return value switch
        {
            null => false,
            string or SlotValue => false,
            byte[] => false,
            bool => false,
            char => false,
            sbyte => false,
            byte => false,
            short => false,
            ushort => false,
            int => false,
            uint => false,
            float => false,
            long => false,
            ulong => false,
            double => false,
            decimal => false,
            _ => true,
        };
    }

    /// <summary>The bounded node adds 40 bytes. Sampled LRU also reserves one to two eight-byte array slots per resident.</summary>
    private sealed class BoundedEstimator : IEntrySizeEstimator<T>
    {
        private readonly IEntrySizeEstimator<T> _inner;
        private readonly int _overhead;

        internal BoundedEstimator(IEntrySizeEstimator<T> inner, int overhead)
        {
            _inner = inner;
            _overhead = overhead;
        }

        public long EstimateBytes(SlotKey key, SlotEntry<T> entry, bool payloadIsCounter) => _overhead + _inner.EstimateBytes(key, entry, payloadIsCounter);

        public long EstimateBytesForEncodedLength(SlotKey key, SlotEntry<T> entry, int knownEncodedLength) =>
            _overhead + _inner.EstimateBytesForEncodedLength(key, entry, knownEncodedLength);

        public long EstimateBytesForMeasuredValue(SlotKey key, SlotEntry<T> entry, long measuredValue) =>
            _overhead + _inner.EstimateBytesForMeasuredValue(key, entry, measuredValue);

        public bool HasUnknownPayloadMagnitude(SlotEntry<T> entry, bool isCounter) => _inner.HasUnknownPayloadMagnitude(entry, isCounter);

        public long MeasureValue(T? value) => _inner.MeasureValue(value);
    }
}
