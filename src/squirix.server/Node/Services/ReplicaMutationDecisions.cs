using System;
using System.Collections.Frozen;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Decides the outcome, the effect and the pinned deadline of each replicated mutation kind from one prepare-time read.</summary>
/// <remarks>
/// One function per kind: it takes the entry the leader's storage holds and the prepare time, and returns everything the record carries
/// about the decision. Nothing after prepare recomputes any of it. Storage keeps an entry past its deadline until a committed record removes
/// it, so the leader decides expiry here, on its own clock: an entry whose deadline is at or before the prepare time is expired. A
/// conditional mutation that finds it expired folds the expiry into its record, which then deletes the key; nothing else changes.
/// </remarks>
internal static class ReplicaMutationDecisions
{
    /// <summary>Decides an adapter access against the entry observed under the replica commit gate.</summary>
    /// <param name="current">The current stored entry, if present.</param>
    /// <param name="now">The leader clock at prepare.</param>
    /// <param name="payload">The transient payload observed by this read, never part of the retained outcome.</param>
    /// <returns>The pinned upsert, expiration tombstone, or result-only decision.</returns>
    internal static ReplicaDecision DecideDistributedAccess(NodeCacheEntry<StoredValue>? current, DateTime now, out ReadOnlyMemory<byte>? payload)
    {
        var access = DistributedCacheAccess.Decide(current, now);
        payload = access.Payload;
        if (access.Expired)
            return Expired(current!);

        var outcome = access.RenewTo != null ? ReplicaOutcomeCodec.Applied : ReplicaOutcomeCodec.NotApplied;
        return access.RenewTo is { } deadline
            ? new ReplicaDecision(PreparedJournalEntryBase.ForReplicaUpsert(current!.Value, current.Version, current.Tags), outcome, deadline.Ticks)
            : new ReplicaDecision(null, outcome, 0);
    }

    /// <summary>Decides an unconditional write: applied, writing the requested entry under its resolved deadline.</summary>
    /// <param name="entry">The requested entry.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>The decision.</returns>
    internal static ReplicaDecision DecideSet(NodeCacheEntry<StoredValue> entry, DateTime now)
    {
        if (entry.PendingWrite is { } write)
            entry = write.Materialize<StoredValue>(now);

        return Upsert(entry.Value, entry.Version, entry.Tags, DeadlineTicks(entry, now));
    }

    /// <summary>Decides a conditional add: applied, writing the requested entry, when the key is absent or expired; otherwise nothing changes.</summary>
    /// <param name="current">The stored entry the leader observed, or <see langword="null" /> when the key is absent.</param>
    /// <param name="entry">The requested entry.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>The decision.</returns>
    internal static ReplicaDecision DecideTryAdd(NodeCacheEntry<StoredValue>? current, NodeCacheEntry<StoredValue> entry, DateTime now) =>
        current == null || IsExpired(current, now) ? DecideSet(entry, now) : Unchanged();

    /// <summary>Decides a value replacement: applied, writing the new value over the observed entry, when the key is live.</summary>
    /// <param name="current">The stored entry the leader observed, or <see langword="null" /> when the key is absent.</param>
    /// <param name="value">The replacement value.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>The decision, which keeps the observed version, tags and deadline; an expired key is deleted and nothing else changes.</returns>
    internal static ReplicaDecision DecideUpdate(NodeCacheEntry<StoredValue>? current, in StoredValue value, DateTime now) => current switch
    {
        null => Unchanged(),
        _ when IsExpired(current, now) => Expired(current),
        _ => Upsert(in value, current.Version, current.Tags, PinnedTicks(current.ExpiresUtc)),
    };

    internal static ReplicaDecision DecideReplaceEntry(NodeCacheEntry<StoredValue>? current, NodeCacheEntry<StoredValue> entry, DateTime now) => current switch
    {
        null => Unchanged(),
        _ when IsExpired(current, now) => Expired(current),
        _ when entry.ExpectedVersion is { } version && current.CurrentVersion != version.Origin => Unchanged(),
        _ when entry.ExpectedVersion != null => Upsert(entry.Value, current.Version, current.Tags, PinnedTicks(current.ExpiresUtc)),
        _ => DecideSet(entry, now),
    };

    /// <summary>Decides an expiration refresh: applied, writing the observed entry under the new deadline, when the key is live.</summary>
    /// <param name="current">The stored entry the leader observed, or <see langword="null" /> when the key is absent.</param>
    /// <param name="now">The prepare time.</param>
    /// <param name="expiration">The new expiration, measured from <paramref name="now" />.</param>
    /// <returns>The decision; an expired key is deleted and nothing else changes.</returns>
    internal static ReplicaDecision DecideTouch(NodeCacheEntry<StoredValue>? current, DateTime now, TimeSpan expiration) => current switch
    {
        null => Unchanged(),
        _ when IsExpired(current, now) => Expired(current),
        _ => Upsert(current.Value, current.Version, current.Tags, PinnedTicks(ExpiresAt(now, expiration))),
    };

    /// <summary>Decides an expiration removal: applied, writing the observed entry without a deadline, when the live entry has one.</summary>
    /// <param name="current">The stored entry the leader observed, or <see langword="null" /> when the key is absent.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>The decision; an expired key is deleted and nothing else changes.</returns>
    internal static ReplicaDecision DecideRemoveExpiration(NodeCacheEntry<StoredValue>? current, DateTime now) => current switch
    {
        null or { ExpiresUtc: null } => Unchanged(),
        _ when IsExpired(current, now) => Expired(current),
        _ => Upsert(current.Value, current.Version, current.Tags, 0),
    };

    /// <summary>Decides a remove: applied when the key is live, with only its applied flag as the outcome; the effect deletes the key either way.</summary>
    /// <param name="current">The stored entry the leader observed, or <see langword="null" /> when the key is absent.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>The decision.</returns>
    internal static ReplicaDecision DecideRemove(NodeCacheEntry<StoredValue>? current, DateTime now)
    {
        var outcome = current == null || IsExpired(current, now)
            ? ReplicaOutcomeCodec.NotApplied
            : ReplicaOutcomeCodec.Applied;
        return new ReplicaDecision(null, outcome, 0);
    }

    /// <summary>Decides an expiration tombstone: when the stored entry is expired, a record that deletes it and reports nothing applied.</summary>
    /// <param name="current">The stored entry the leader observed, or <see langword="null" /> when the key is absent.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>The decision, or <see langword="null" /> when the key is absent or live and no tombstone is needed.</returns>
    internal static ReplicaDecision? DecideExpire(NodeCacheEntry<StoredValue>? current, DateTime now) =>
        current != null && IsExpired(current, now) ? Expired(current) : null;

    /// <summary>Returns the passed deadline of an expired entry as the UTC ticks an expiring record carries.</summary>
    /// <param name="current">The expired entry.</param>
    /// <returns>The deadline ticks, at least one, so the record always carries a deadline.</returns>
    private static long ExpiredTicks(NodeCacheEntry<StoredValue> current) => Math.Max(1L, current.ExpiresUtc.GetValueOrDefault().Ticks);

    /// <summary>Returns the effective absolute deadline of an entry written at <paramref name="now" />.</summary>
    /// <param name="entry">The entry to write.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns>
    /// The UTC ticks of the earlier of the entry's absolute expiration and its relative expiration measured from
    /// <paramref name="now" />, at least one; zero when the entry never expires.
    /// </returns>
    /// <remarks>
    /// The relative expiration is resolved here, once, so a replay of the record keeps the deadline of the original write
    /// instead of measuring the relative expiration again from the replay time.
    /// </remarks>
    private static long DeadlineTicks(NodeCacheEntry<StoredValue> entry, DateTime now)
    {
        var deadline = entry.ExpiresUtc;
        if (entry.Expiration is { } expiration && (deadline == null || ExpiresAt(now, expiration) < deadline))
            deadline = ExpiresAt(now, expiration);

        return PinnedTicks(deadline);
    }

    /// <summary>Decides the deletion of an expired entry: nothing applied, no payload, and the passed deadline the record carries.</summary>
    /// <param name="current">The expired entry.</param>
    /// <returns>The decision.</returns>
    private static ReplicaDecision Expired(NodeCacheEntry<StoredValue> current) => new(null, ReplicaOutcomeCodec.NotApplied, ExpiredTicks(current));

    private static DateTime ExpiresAt(DateTime now, TimeSpan expiration) => now.SaturatedAdd(expiration);

    /// <summary>Tells whether the leader decides an entry expired: its deadline is at or before the prepare time.</summary>
    /// <param name="current">The stored entry.</param>
    /// <param name="now">The prepare time.</param>
    /// <returns><see langword="true" /> when the entry has a deadline at or before <paramref name="now" />.</returns>
    private static bool IsExpired(NodeCacheEntry<StoredValue> current, DateTime now) => current.ExpiresUtc is { } deadline && deadline.Ticks <= now.Ticks;

    /// <summary>Pins a deadline to whole milliseconds, the precision the journal and the snapshots store, so every copy of the entry agrees.</summary>
    /// <param name="expiresUtc">The deadline, or <see langword="null" /> for none.</param>
    /// <returns>The UTC ticks of the pinned deadline; zero for none.</returns>
    private static long PinnedTicks(DateTime? expiresUtc) => JournalEntryExpirationMaterializer.PinToJournalPrecision(expiresUtc)?.Ticks ?? 0;

    private static ReplicaDecision Unchanged() => new(null, ReplicaOutcomeCodec.NotApplied, 0);

    /// <summary>Decides an upsert of the entry, refusing one the apply would refuse.</summary>
    /// <param name="value">The value.</param>
    /// <param name="version">The entry version.</param>
    /// <param name="tags">The entry tags.</param>
    /// <param name="expiresUtcTicks">The pinned deadline in UTC ticks, or zero.</param>
    /// <returns>The decision.</returns>
    /// <exception cref="Errors.SquirixException">The entry, with its deadline, exceeds the entry size or tag limits.</exception>
    /// <remarks>
    /// The apply writes the entry with its deadline through the cache journal, which refuses an oversized entry. Refused there, after the
    /// majority, the entry would stay pending and block the group; refused here, nothing is appended and the caller gets the limit error.
    /// </remarks>
    private static ReplicaDecision Upsert(in StoredValue value, long version, FrozenDictionary<string, string>? tags, long expiresUtcTicks)
    {
        var prepared = PreparedJournalEntryBase.ForReplicaUpsert(in value, version, tags);
        return new ReplicaDecision(prepared, ReplicaOutcomeCodec.Applied, expiresUtcTicks);
    }

    /// <summary>The outcome, effect payload and pinned deadline the leader decided for one mutation.</summary>
    /// <param name="Entry">The entry an upserting record writes, or null when the effect is a delete or nothing.</param>
    /// <param name="Outcome">The canonical outcome the client, the log and the idempotency state share.</param>
    /// <param name="ExpiresUtcTicks">The pinned absolute deadline of the written entry, or zero.</param>
    [Immutable]
    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct ReplicaDecision(PreparedJournalEntryBase? Entry, ReadOnlyMemory<byte> Outcome, long ExpiresUtcTicks)
    {
        /// <summary>Gets the entry an upserting record writes, or null when the effect is a delete or nothing.</summary>
        internal PreparedJournalEntryBase? Entry { get; } = Entry;

        /// <summary>Gets the canonical outcome the client, the log and the idempotency state share.</summary>
        internal ReadOnlyMemory<byte> Outcome { get; } = Outcome;
    }
}
