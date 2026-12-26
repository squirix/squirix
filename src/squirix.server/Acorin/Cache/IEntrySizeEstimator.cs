using System;
using System.Collections.Frozen;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Cache;

/// <summary>Bounded deterministic approximate byte estimate for a live cache entry (v0.7.x). Not exact CLR heap usage.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal interface IEntrySizeEstimator<T>
{
    /// <summary>Estimates stored footprint using namespace/key lengths, tags, version/expiration metadata, and typed or counter payload hints.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="entry">The observed cache entry snapshot.</param>
    /// <param name="payloadIsCounter">When <see langword="true" />, the payload uses the dedicated counter representation.</param>
    /// <returns>The approximate byte footprint for the entry.</returns>
    long EstimateBytes(SlotKey key, SlotEntry<T> entry, bool payloadIsCounter);

    /// <summary>Estimates stored footprint from entry fields, without materializing a <see cref="SlotEntry{T}" />.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="value">The cached value.</param>
    /// <param name="version">The monotonic entry version.</param>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <param name="tags">Optional user-defined tags.</param>
    /// <param name="payloadIsCounter">When <see langword="true" />, the payload uses the dedicated counter representation.</param>
    /// <returns>The approximate byte footprint for the entry.</returns>
    long EstimateBytes(SlotKey key, T? value, long version, DateTime? expiresUtc, TimeSpan? expiration, FrozenDictionary<string, string>? tags, bool payloadIsCounter) =>
        EstimateBytes(key, new SlotEntry<T>(value, version, expiresUtc, expiration, tags), payloadIsCounter);

    /// <summary>Estimates the footprint of a non-counter entry, reusing an encoded length the caller knows.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="entry">The observed cache entry snapshot, without a relative expiration.</param>
    /// <param name="knownEncodedLength">The journal-encoded length of <paramref name="entry" />: the bytes it was encoded to or decoded from.</param>
    /// <returns>The approximate byte footprint for the entry.</returns>
    long EstimateBytesForEncodedLength(SlotKey key, SlotEntry<T> entry, int knownEncodedLength);

    /// <summary>Estimates the footprint of a non-counter entry from entry fields, reusing an encoded length the caller knows.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="value">The cached value.</param>
    /// <param name="version">The monotonic entry version.</param>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <param name="tags">Optional user-defined tags.</param>
    /// <param name="knownEncodedLength">The journal-encoded length of the entry.</param>
    /// <returns>The approximate byte footprint for the entry.</returns>
    long EstimateBytesForEncodedLength(
        SlotKey key,
        T? value,
        long version,
        DateTime? expiresUtc,
        TimeSpan? expiration,
        FrozenDictionary<string, string>? tags,
        int knownEncodedLength) => EstimateBytesForEncodedLength(key, new SlotEntry<T>(value, version, expiresUtc, expiration, tags), knownEncodedLength);

    /// <summary>Estimates the footprint of a non-counter entry from a measurement of its value, without reading the value again.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="entry">The observed cache entry snapshot, without a relative expiration.</param>
    /// <param name="measuredValue">The result of <see cref="MeasureValue" /> for the value of <paramref name="entry" />.</param>
    /// <returns>The same estimate <see cref="EstimateBytes(SlotKey, SlotEntry{T}, bool)" /> returns for <paramref name="entry" />.</returns>
    long EstimateBytesForMeasuredValue(SlotKey key, SlotEntry<T> entry, long measuredValue);

    /// <summary>Estimates the footprint of a non-counter entry from entry fields and a measurement of its value.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="value">The cached value.</param>
    /// <param name="version">The monotonic entry version.</param>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <param name="tags">Optional user-defined tags.</param>
    /// <param name="measuredValue">The result of <see cref="MeasureValue" /> for the value.</param>
    /// <returns>The same estimate <see cref="EstimateBytes(SlotKey, SlotEntry{T}, bool)" /> returns for the entry fields.</returns>
    long EstimateBytesForMeasuredValue(
        SlotKey key,
        T? value,
        long version,
        DateTime? expiresUtc,
        TimeSpan? expiration,
        FrozenDictionary<string, string>? tags,
        long measuredValue) => EstimateBytesForMeasuredValue(key, new SlotEntry<T>(value, version, expiresUtc, expiration, tags), measuredValue);

    /// <summary>Returns whether the estimator cannot bound payload growth conservatively for admission checks.</summary>
    /// <param name="entry">The observed cache entry snapshot.</param>
    /// <param name="isCounter">When <see langword="true" />, the payload uses the dedicated counter representation.</param>
    /// <returns><see langword="true" /> when admission should treat growth magnitude as unknown.</returns>
    bool HasUnknownPayloadMagnitude(SlotEntry<T> entry, bool isCounter);

    /// <summary>Measures what <paramref name="value" /> adds to the estimate of a non-counter entry; the cost is proportional to the value and takes no lock.</summary>
    /// <param name="value">The value to measure.</param>
    /// <returns>The measurement, to pass to <see cref="EstimateBytesForMeasuredValue(SlotKey, SlotEntry{T}, long)" />.</returns>
    long MeasureValue(T? value);
}
