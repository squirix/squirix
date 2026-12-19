using System.Collections.Frozen;
using System.Text;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Server-side entry-size approximation for admission decisions over consumer entries.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal sealed class AdmissionSizeEstimator<T> : IAdmissionSizeEstimator<T>
{
    private const int FixedPerEntryOverheadBytes = 136;
    private const int EncodedNumberBytes = sizeof(long);
    private const int UnknownTypedPayloadFallbackBytes = 128;
    private const int DeadlineIndexBytes = 2 * (24 + sizeof(long));

    private readonly int _overhead;

    internal AdmissionSizeEstimator()
    {
    }

    private AdmissionSizeEstimator(int overhead)
    {
        _overhead = overhead;
    }

    /// <inheritdoc />
    public long EstimateBytes(CacheKey key, NodeCacheEntry<T> entry, bool payloadIsCounter) =>
        _overhead + EstimateWithPayload(key, entry, payloadIsCounter ? sizeof(long) : EstimateTypedPayloadBytes(entry.Value));

    /// <inheritdoc />
    public long MeasureValue(T? value) => EstimateTypedPayloadBytes(value);

    /// <inheritdoc />
    public long EstimateBytesForMeasuredValue(CacheKey key, NodeCacheEntry<T> entry, long measuredValue) => _overhead + EstimateWithPayload(key, entry, measuredValue);

    /// <inheritdoc />
    /// <remarks>Typed estimates derive from the value, so the known length is not used.</remarks>
    public long EstimateBytesForEncodedLength(CacheKey key, NodeCacheEntry<T> entry, int knownEncodedLength) => EstimateBytes(key, entry, false);

    /// <inheritdoc />
    public bool HasUnknownPayloadMagnitude(NodeCacheEntry<T> entry, bool isCounter) => !isCounter && IsUnknownTypedPayloadEstimate(entry.Value);

    /// <summary>Includes the resident policy metadata in estimates used by admission.</summary>
    /// <param name="estimator">Base entry-size estimator.</param>
    /// <param name="options">Eviction configuration.</param>
    /// <returns>The estimator appropriate for this cache.</returns>
    internal static IAdmissionSizeEstimator<T> ForEviction(IAdmissionSizeEstimator<T> estimator, EvictionOptions options)
    {
        if (!options.Enabled || estimator is BoundedEstimator)
            return estimator;

        var overhead = options.Policy == EvictionPolicyType.Lru ? 52 : 40;
        if (estimator is AdmissionSizeEstimator<T> builtIn)
            return builtIn._overhead == 0 ? new AdmissionSizeEstimator<T>(overhead) : estimator;

        return new BoundedEstimator(estimator, overhead);
    }

    /// <summary>Gets the additional index bytes when an entry gains an absolute deadline.</summary>
    /// <param name="entry">The stored entry.</param>
    /// <returns>The additional index bytes.</returns>
    internal static long DeadlineIndexGrowthOf(NodeCacheEntry<T> entry) => DeadlineIndexBytes - DeadlineIndexBytesOf(entry);

    private static long DeadlineIndexBytesOf(NodeCacheEntry<T> entry) => HasDeadline(entry) ? DeadlineIndexBytes : 0;

    private static bool HasDeadline(NodeCacheEntry<T> entry) => entry.ExpiresUtc != null || entry.Expiration != null;

    private static long EstimateWithPayload(CacheKey key, NodeCacheEntry<T> entry, long payloadBytes)
    {
        long n = FixedPerEntryOverheadBytes;
        n += Encoding.UTF8.GetByteCount(key.Namespace);
        n += Encoding.UTF8.GetByteCount(key.Key);
        n += DeadlineIndexBytesOf(entry);
        n += EstimateTagsBytes(entry.Tags);
        n += payloadBytes;
        return n;
    }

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

    private static bool IsUnknownTypedPayloadEstimate(T? value)
    {
        return value switch
        {
            null => false,
            string or StoredValue or JsonUtf8Value => false,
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

    private static long EstimateTypedPayloadBytes(T? value)
    {
        // A dedicated null arm detects actual null presence for unconstrained T; comparing against
        // default(T) would also zero-size valid payloads such as 0 or default-valued structs.
        // Numeric arms live in EstimateNumericOrFallbackBytes so this dispatch stays small.
        return value switch
        {
            null => 0,
            StoredValue stored => stored.EstimatedPayloadBytes,
            JsonUtf8Value json => json.Length + JsonUtf8Value.OverheadBytes,
            string s => long.CreateChecked(s.Length) * sizeof(char),
            byte[] bytes => bytes.LongLength,
            bool => sizeof(bool),
            char => sizeof(char),
            decimal => sizeof(decimal),
            _ => EstimateNumericOrFallbackBytes(value),
        };
    }

    private static long EstimateNumericOrFallbackBytes(T? value) => value switch
    {
        // The entry codec returns every number at its stored width after a restart or a replicated apply, so each counts at that width.
        sbyte or byte => EncodedNumberBytes,
        short or ushort => EncodedNumberBytes,
        int or uint or float => EncodedNumberBytes,
        long or ulong or double => EncodedNumberBytes,
        _ => UnknownTypedPayloadFallbackBytes,
    };

    /// <summary>The bounded node adds 40 bytes. Sampled LRU also reserves one to two eight-byte array slots per resident.</summary>
    private sealed class BoundedEstimator : IAdmissionSizeEstimator<T>
    {
        private readonly IAdmissionSizeEstimator<T> _inner;
        private readonly int _overhead;

        internal BoundedEstimator(IAdmissionSizeEstimator<T> inner, int overhead)
        {
            _inner = inner;
            _overhead = overhead;
        }

        public long EstimateBytes(CacheKey key, NodeCacheEntry<T> entry, bool payloadIsCounter) =>
            _overhead + _inner.EstimateBytes(key, entry, payloadIsCounter);

        public long EstimateBytesForEncodedLength(CacheKey key, NodeCacheEntry<T> entry, int knownEncodedLength) =>
            _overhead + _inner.EstimateBytesForEncodedLength(key, entry, knownEncodedLength);

        public long MeasureValue(T? value) => _inner.MeasureValue(value);

        public long EstimateBytesForMeasuredValue(CacheKey key, NodeCacheEntry<T> entry, long measuredValue) =>
            _overhead + _inner.EstimateBytesForMeasuredValue(key, entry, measuredValue);

        public bool HasUnknownPayloadMagnitude(NodeCacheEntry<T> entry, bool isCounter) =>
            _inner.HasUnknownPayloadMagnitude(entry, isCounter);
    }
}
