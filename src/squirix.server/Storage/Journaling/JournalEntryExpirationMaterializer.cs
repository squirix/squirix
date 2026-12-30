using System;
using Squirix.Server.Core;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Normalizes cache entry expiration for durable journal write and recovery replay.</summary>
internal static class JournalEntryExpirationMaterializer
{
    /// <summary>
    /// Resolves a relative expiration against <paramref name="utcNow" /> into one absolute deadline, so the journal
    /// frame and the in-memory apply of the same mutation share it instead of each reading its own clock.
    /// </summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="entry">The entry to write.</param>
    /// <param name="utcNow">The write instant the relative expiration is measured from.</param>
    /// <returns>The entry itself when it has no relative expiration; otherwise a copy with only the absolute deadline.</returns>
    internal static NodeCacheEntry<T> ForDurableWrite<T>(NodeCacheEntry<T> entry, DateTime utcNow)
    {
        if (entry.PendingWrite is { } write)
            return write.Materialize<T>(utcNow);

        if (entry.Expiration is not { } relative)
            return PinAbsoluteOnly(entry);

        var relativeDeadline = utcNow.SaturatedAdd(relative);
        var effective = entry.ExpiresUtc is { } absolute && absolute < relativeDeadline ? absolute : relativeDeadline;
        return new NodeCacheEntry<T>(entry.Value, entry.Version, NormalizeDeadline(effective), tags: entry.Tags) { ReplicaOrigin = entry.ReplicaOrigin, InheritedVersion = entry.InheritedVersion };
    }

    /// <summary>Returns a deadline of the same encoded length as the one the journal frame of this entry will store.</summary>
    /// <param name="expiresUtc">The absolute deadline, or <see langword="null" /> for none.</param>
    /// <param name="expiration">The relative expiration, or <see langword="null" /> for none.</param>
    /// <returns>
    /// <paramref name="expiresUtc" />, or a placeholder when only a relative expiration is set: the durable write resolves it to one absolute
    /// deadline, whose encoded length does not depend on its value.
    /// </returns>
    internal static DateTime? ForJournalSizing(DateTime? expiresUtc, TimeSpan? expiration) => expiresUtc ?? (expiration == null ? null : DateTime.MaxValue);

    /// <summary>Returns the deadline a journal frame stores; a relative expiration must already be resolved against the server clock.</summary>
    /// <param name="expiresUtc">The absolute deadline, or <see langword="null" /> for none.</param>
    /// <param name="expiration">The relative expiration, which must be <see langword="null" />.</param>
    /// <returns>The absolute deadline the frame stores.</returns>
    /// <exception cref="InvalidOperationException"><paramref name="expiration" /> is set: resolve it with <see cref="ForDurableWrite{T}" /> first.</exception>
    internal static DateTime? ForJournalWrite(DateTime? expiresUtc, TimeSpan? expiration) => expiration == null
        ? expiresUtc
        : throw new InvalidOperationException("A relative expiration must be resolved to an absolute deadline on the server clock before it is journaled.");

    internal static NodeCacheEntry<T> ForRecoveryInsert<T>(NodeCacheEntry<T> entry, long writtenUnixMs)
    {
        if (entry.Expiration is not { } relative || writtenUnixMs <= 0)
            return entry;

        var time = DateTimeOffset.FromUnixTimeMilliseconds(writtenUnixMs).UtcDateTime;
        var relativeDeadline = time.SaturatedAdd(relative);
        var effective = entry.ExpiresUtc is { } absolute && absolute < relativeDeadline ? absolute : relativeDeadline;
        return new NodeCacheEntry<T>(entry.Value, entry.Version, effective, tags: entry.Tags) { ReplicaOrigin = entry.ReplicaOrigin, InheritedVersion = entry.InheritedVersion };
    }

    /// <summary>Decides whether a journaled entry is expired at <paramref name="utcNow" />, the server clock of the node replaying it.</summary>
    /// <param name="expiresUtc">The absolute deadline, or <see langword="null" /> for none.</param>
    /// <param name="expiration">The relative expiration, or <see langword="null" /> for none.</param>
    /// <param name="writtenUnixMs">The frame write time a relative expiration is measured from, or zero when unknown.</param>
    /// <param name="utcNow">The server clock time of the replay.</param>
    /// <returns><see langword="true" /> when the entry is expired.</returns>
    internal static bool IsExpiredForRecovery(DateTime? expiresUtc, TimeSpan? expiration, long writtenUnixMs, DateTime utcNow)
    {
        if (expiresUtc is { } utc && utc <= utcNow)
            return true;

        if (expiration is not { } relative)
            return false;

        if (relative <= TimeSpan.Zero)
            return true;

        if (writtenUnixMs <= 0)
            return false;

        var writtenAt = DateTimeOffset.FromUnixTimeMilliseconds(writtenUnixMs).UtcDateTime;
        return writtenAt.SaturatedAdd(relative) <= utcNow;
    }

    /// <summary>Reserves zero ticks for the absence of an expiration in the replica log.</summary>
    /// <param name="expiresUtc">The optional absolute expiration.</param>
    /// <returns>The deadline or the first representable tick for a zero timestamp.</returns>
    internal static DateTime? NormalizeDeadline(DateTime? expiresUtc) =>
        expiresUtc is { Ticks: 0 } ? new DateTime(1, DateTimeKind.Utc) : expiresUtc;

    private static NodeCacheEntry<T> PinAbsoluteOnly<T>(NodeCacheEntry<T> entry)
    {
        var pinned = NormalizeDeadline(entry.ExpiresUtc);
        return pinned == entry.ExpiresUtc
            ? entry
            : new NodeCacheEntry<T>(entry.Value, entry.Version, pinned, tags: entry.Tags) { ReplicaOrigin = entry.ReplicaOrigin, InheritedVersion = entry.InheritedVersion };
    }
}
