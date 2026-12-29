using System;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Prepares replicated cache mutations that carry the outcome and the effect the leader decided.</summary>
/// <remarks>
/// Each mutation is decided once, from one prepare-time read of the key and one reading of the clock: the outcome, the effect and the
/// pinned deadline all come from that decision and travel in the record. Applying the record executes the decision without reading
/// a clock or the cache again, so nothing after prepare can change what the client was told. Commits run serialized per group and no
/// prepare runs while an appended entry is unapplied, so the decision always sees every earlier effect. The factory also rebuilds
/// recovered uncommitted log entries, taking their outcome from the record.
/// </remarks>
[Immutable]
internal sealed class ReplicaMutationFactory : IReplicaTailRebuilder
{
    private readonly TimeProvider _clock;
    private readonly string _groupId;
    private readonly IRequestCache<StoredValue> _local;
    private readonly IServerLogger _log;
    private readonly ulong _term;

    /// <summary>Initializes a new instance of the <see cref="ReplicaMutationFactory" /> class.</summary>
    /// <param name="local">Local cache pipeline used for prepare-time reads and follower applies.</param>
    /// <param name="groupId">Owned replica group identifier.</param>
    /// <param name="term">Static leader term for prepared mutations.</param>
    /// <param name="clock">Time source that pins the absolute expiration deadlines of prepared records.</param>
    /// <param name="log">Logger of the records found inconsistent at prepare.</param>
    /// <param name="selectCapacityVictim">Selects a resident in the original owner's scope, when bounded.</param>
    internal ReplicaMutationFactory(
        IRequestCache<StoredValue> local,
        string groupId,
        ulong term,
        TimeProvider clock,
        IServerLogger log,
        Func<CacheKey, CacheKey?>? selectCapacityVictim = null)
    {
        ArgumentNullException.ThrowIfNull(local);
        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        ArgumentOutOfRangeException.ThrowIfZero(term);
        ArgumentNullException.ThrowIfNull(clock);
        ArgumentNullException.ThrowIfNull(log);
        _local = local;
        _groupId = groupId;
        _term = term;
        _clock = clock;
        _log = log;
        SelectCapacityVictim = selectCapacityVictim;
    }

    internal AtomicRemovalWriter AtomicRemovals => new(this);

    internal ReplicaEntryPolicy EntryPolicy { private get; init; }

    internal ReplicaExpiryQuorum? ExpiryQuorum { private get; init; }

    internal Func<bool>? HasMemberPressure { private get; init; }

    internal Func<CacheKey, string, (bool Exists, CacheKey? Victim)>? InspectGrant { get; init; }

    internal RangeParticipant? RangeWriter { private get; init; }

    internal ReplacementAdmission<StoredValue>? ReplacementAdmission { private get; init; }

    internal Func<CacheKey, CacheKey?>? SelectCapacityVictim { get; }

    /// <inheritdoc />
    public PreparedReplicaMutation Rebuild(FollowerLogEntry entry)
    {
        if (ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan))
            return RebuildControl(in entry);

        var record = RangeMutationCodec.HasMarker(entry.PayloadSpan)
            ? RangeMutationCodec.Read(entry.Payload, new HandoffLogPosition(entry.LogIndex, entry.Term), out _)
            : DecodeRecord(entry.Payload, entry.LogIndex);
        if (record.LogIndex != entry.LogIndex || record.Term != entry.Term)
            throw new InvalidDataException($"Replica log entry {entry.LogIndex} carries the record of another position.");

        // The record carries the decided outcome and effect; a record whose two disagree is refused instead of rebuilt.
        _ = ReplicaCacheApplier.ResolveEffect(in record);
        var identity = new ReplicaOperationIdentity(_groupId, record.OperationScope, record.OperationId, record.OperationFingerprint);
        var payload = new ReplicaMutationPayload(entry.Payload, record.OutcomePayload, Crc32C.Compute(entry.PayloadSpan));
        return new PreparedReplicaMutation(identity, entry.Term, entry.LogIndex, payload)
        {
            RoutingKey = EntryPolicy.IsDynamic ? record.KeyPayload.ToArray() : null,
        };
    }

    internal PreparedReplicaMutation PrepareCatalog(CatalogLogCommand command)
    {
        if (command.Term != _term)
            throw new InvalidOperationException("Catalog command belongs to a different leadership term.");

        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        return RebuildControl(in entry);
    }

    /// <summary>Prepares an adapter access against the authoritative entry inside the group commit gate.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="refresh">Whether to omit the returned value.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">The group commit budget token.</param>
    /// <returns>The mutation with a compact outcome, and the separately owned transient read payload.</returns>
    internal async ValueTask<(PreparedReplicaMutation Mutation, ReadOnlyMemory<byte>? Payload)> PrepareDistributedAccessAsync(
        string operationId,
        string cacheName,
        string key,
        bool refresh,
        ulong index,
        CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current, current?.ExpiresUtc != null);
        var decision = ReplicaMutationDecisions.DecideDistributedAccess(current, now, out var payload);
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            ReplicaOperationFingerprints.DistributedAccess(operationId, cacheName, key, refresh),
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            refresh ? ReplicaMutationKinds.DistributedRefresh : ReplicaMutationKinds.DistributedGet,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        var mutation = Build(cacheName, record, index, key, decision.Entry);
        EnsureDistributedRecordFits(mutation.CanonicalPayload.Length);
        return (mutation, refresh ? null : payload);
    }

    /// <summary>Prepares the expiration tombstone of a key whose stored entry the leader finds expired at prepare time.</summary>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The tombstone, or none and the stored entry when the key is absent or still live.</returns>
    /// <remarks>
    /// The tombstone takes its identity from the expired entry, its version and its passed deadline, under the scope reserved for expiration,
    /// so a repeated expiry of the same entry keeps one identity and no client operation can share it.
    /// </remarks>
    internal async ValueTask<(PreparedReplicaMutation? Tombstone, NodeCacheEntry<StoredValue>? Current)> PrepareExpireAsync(
        string cacheName,
        string key,
        ulong index,
        CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current);
        if (current == null || ReplicaMutationDecisions.DecideExpire(current, now) is not var (_, outcome, deadlineTicks))
            return (null, current);

        var operationId = ReplicaExpirationOperationId.Create(_groupId, cacheName, key, current.Version, new DateTime(deadlineTicks, DateTimeKind.Utc));
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            ReplicaExpirationOperationId.OperationScope,
            ReplicaOperationFingerprints.Expire(cacheName, key, current.Version, deadlineTicks),
            GroupRecordKinds.Expiration,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.Expire,
            ReadOnlyMemory<byte>.Empty,
            outcome,
            deadlineTicks,
            now.Ticks,
            0);
        return (Build(ReplicaExpirationOperationId.OperationScope, record, index, key), null);
    }

    /// <summary>Prepares the no-op that commits the term of this factory: it touches no cache and answers no client retry.</summary>
    /// <param name="index">Reserved group log index.</param>
    /// <returns>The prepared no-op, whose identity is derived from the term and the index.</returns>
    /// <remarks>A leader commits it before it serves: an entry of its own term covers every older entry its log holds.</remarks>
    internal PreparedReplicaMutation PrepareLeaderTerm(ulong index)
    {
        var record = new ReplicaLogRecord(
            index,
            _term,
            ReplicaLeaderOperationId.Create(_term, index),
            ReplicaLeaderOperationId.OperationScope,
            ReplicaLeaderOperationId.Fingerprint(_groupId, _term),
            GroupRecordKinds.LeaderTerm,
            string.Empty,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.LeaderNoop,
            ReadOnlyMemory<byte>.Empty,
            ReplicaOutcomeCodec.NotApplied,
            0,
            _clock.GetUtcNow().UtcDateTime.Ticks,
            0);
        return Build(ReplicaLeaderOperationId.OperationScope, record, index);
    }

    /// <summary>Prepares a replicated remove with only its boolean result as the outcome.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The prepared mutation.</returns>
    /// <remarks>The record deletes the key whatever the leader observed: a key the leader found absent or expired may still be held by a replica.</remarks>
    internal async ValueTask<PreparedReplicaMutation> PrepareRemoveAsync(string operationId, string cacheName, string key, ulong index, CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current);
        var decision = ReplicaMutationDecisions.DecideRemove(current, now);
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            ReplicaOperationFingerprints.Remove(operationId, cacheName, key),
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.Remove,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        return Build(cacheName, record, index, key, decision.Entry);
    }

    /// <summary>Prepares a replicated expiration removal, a client mutation scoped to its cache like every other one.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The prepared mutation.</returns>
    internal async ValueTask<PreparedReplicaMutation> PrepareRemoveExpirationAsync(
        string operationId,
        string cacheName,
        string key,
        ulong index,
        CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current);
        var decision = ReplicaMutationDecisions.DecideRemoveExpiration(current, now);
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            ReplicaOperationFingerprints.RemoveExpiration(operationId, cacheName, key),
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.RemoveExpiration,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        return Build(cacheName, record, index, key, decision.Entry);
    }

    internal async ValueTask<PreparedReplicaMutation> PrepareReplaceEntryAsync(
        string operationId,
        string cacheName,
        string key,
        NodeCacheEntry<StoredValue> entry,
        ulong index,
        CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current, entry.ExpectedVersion == null && UsesRelativeTime(entry));
        if (entry.ExpectedVersion != null && !EntryPolicy.IsDynamic)
            throw new ServerCallException(FrameStatus.Unimplemented, "Versioned updates require a dynamic replica group.");

        var decision = ReplicaMutationDecisions.DecideReplaceEntry(current, entry, now);
        if (decision.Entry != null && ReplacementAdmission is { } admission)
        {
            var replacement = entry.ExpectedVersion != null ? new NodeCacheEntry<StoredValue>(entry.Value, current!.Version, current.ExpiresUtc, tags: current.Tags) : entry;
            admission.Check(new CacheKey(cacheName, key), current!, replacement, HasMemberPressure);
        }

        return BuildUpdate(operationId, cacheName, key, index, now, ReplicaOperationFingerprints.ReplaceEntry(operationId, cacheName, key, entry), in decision);
    }

    /// <summary>Prepares a replicated unconditional write.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="entry">Entry to write.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <returns>The prepared mutation.</returns>
    internal PreparedReplicaMutation PrepareSet(string operationId, string cacheName, string key, NodeCacheEntry<StoredValue> entry, ulong index)
    {
        ArgumentNullException.ThrowIfNull(entry);
        var now = DecisionTime(null, UsesRelativeTime(entry));
        var decision = ReplicaMutationDecisions.DecideSet(entry, now);
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            ReplicaOperationFingerprints.Set(operationId, cacheName, key, entry),
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.Set,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        var mutation = Build(cacheName, record, index, key, decision.Entry);
        if (entry.PendingWrite is not { HasSlidingExpiration: true })
            return mutation;

        // Renewals keep the same entry and compact outcome; only the mutation kind can require more bytes.
        var extraBytes = ReplicaMutationKinds.DistributedRefresh.Length - ReplicaMutationKinds.Set.Length;
        long recordBytes = mutation.CanonicalPayload.Length;
        EnsureDistributedRecordFits(recordBytes + extraBytes);
        return mutation;
    }

    /// <summary>Prepares a replicated conditional expiration refresh.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="expiration">New expiration.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The prepared mutation.</returns>
    /// <remarks>
    /// The record carries the touched entry and pins its absolute deadline, prepare time plus <paramref name="expiration" />, in
    /// <c language="csharp">ExpiresUtcTicks</c>, so every apply of it (a replay included) sets the same deadline instead of
    /// extending it from the apply time. The fingerprint covers the requested <paramref name="expiration" /> but not the deadline:
    /// a retry prepared at a later time keeps its operation identity, and the same identifier with another expiration is a mismatch.
    /// </remarks>
    internal async ValueTask<PreparedReplicaMutation> PrepareTouchAsync(
        string operationId,
        string cacheName,
        string key,
        TimeSpan expiration,
        ulong index,
        CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current, current != null);
        var decision = ReplicaMutationDecisions.DecideTouch(current, now, expiration);
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            ReplicaOperationFingerprints.Touch(operationId, cacheName, key, expiration),
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.Touch,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        return Build(cacheName, record, index, key, decision.Entry);
    }

    /// <summary>Prepares a replicated conditional add.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="entry">Entry to add when absent.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The prepared mutation.</returns>
    internal async ValueTask<PreparedReplicaMutation> PrepareTryAddAsync(
        string operationId,
        string cacheName,
        string key,
        NodeCacheEntry<StoredValue> entry,
        ulong index,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current, UsesRelativeTime(entry));
        var decision = ReplicaMutationDecisions.DecideTryAdd(current, entry, now);
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            ReplicaOperationFingerprints.AddIfAbsent(operationId, cacheName, key, entry),
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.TryAdd,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        return Build(cacheName, record, index, key, decision.Entry);
    }

    /// <summary>Prepares a replicated value replacement.</summary>
    /// <param name="operationId">Client operation identifier.</param>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="value">Replacement value.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The prepared mutation.</returns>
    internal async ValueTask<PreparedReplicaMutation> PrepareUpdateAsync(
        string operationId,
        string cacheName,
        string key,
        StoredValue value,
        ulong index,
        CancellationToken cancellationToken)
    {
        var current = await _local.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        var now = DecisionTime(current);
        var decision = ReplicaMutationDecisions.DecideUpdate(current, in value, now);
        return BuildUpdate(operationId, cacheName, key, index, now, ReplicaOperationFingerprints.Update(operationId, cacheName, key, in value), in decision);
    }

    private static ReplicaLogRecord DecodeRecord(ReadOnlyMemory<byte> payload, ulong logIndex) => ReplicaLogCodec.DecodeBorrowed(payload) ??
                                                                                                  ThrowHelper.Throw<ReplicaLogRecord>(
                                                                                                      new InvalidDataException(
                                                                                                          $"Replica log entry {logIndex} carries an undecodable canonical payload."));

    private static void EnsureDistributedRecordFits(long bytes)
    {
        // Keep the same wire headroom as state transfer for the peer envelope and framing.
        if (bytes > ReplicaTransferOptions.MessageBudgetBytes)
            throw new ServerCallException(FrameStatus.ResourceExhausted, "The distributed renewal record exceeds the replication message budget.");
    }

    private static bool UsesRelativeTime(NodeCacheEntry<StoredValue> entry) =>
        entry.Expiration != null || entry.PendingWrite is { HasSlidingExpiration: true } or { TtlTicks: not null };

    /// <summary>Encodes a decided record and checks that its effect agrees with its outcome.</summary>
    /// <remarks>
    /// Only the shape is checked: the entry the decision just encoded is not decoded again on every write. The mutation retains its fingerprint, immutable outcome and canonical payload
    /// without copying them.
    /// </remarks>
    /// <param name="scope">Operation scope.</param>
    /// <param name="record">The decided record.</param>
    /// <param name="index">Reserved group log index.</param>
    /// <param name="key">The textual key encoded directly, or null for a keyless record.</param>
    /// <param name="entry">The decided upsert entry, or null for a mutation without an entry.</param>
    /// <returns>The prepared mutation, carrying the outcome of the record.</returns>
    /// <exception cref="InvalidDataException">The record is inconsistent, which is a defect of the decision; nothing was appended yet.</exception>
    /// <exception cref="ServerCallException">The insertion and its eviction exceed the replication message budget.</exception>
    private PreparedReplicaMutation Build(string scope, ReplicaLogRecord record, ulong index, string? key = null, PreparedJournalEntryBase? entry = null)
    {
        record = WithCapacityVictim(record, key, entry);

        byte[] canonical;
        if (entry == null)
        {
            canonical = ReplicaLogCodec.Encode(in record, key);
        }
        else
        {
            canonical = ReplicaLogCodec.AllocateRecord(in record, key, entry.EncodedLength, out var mutation);
            JournalEntryPayload.WritePrepared(in entry, mutation.Span);
            record = record with { MutationPayload = mutation };
        }

        try
        {
            _ = ReplicaCacheApplier.ResolveShape(in record);
        }
        catch (InvalidDataException error)
        {
            ReplicaCommitLog.ReplicaInconsistentDecision(_log, _groupId, error);
            throw;
        }

        var receiptBytes = 0;
        if (EntryPolicy.RangeCluster is not null && !string.Equals(record.RecordKind, GroupRecordKinds.LeaderTerm, StringComparison.Ordinal))
        {
            var writer = RangeWriter ?? ThrowHelper.Throw<RangeParticipant>(ServerOpContract.SlotTransferInProgress());
            var decoded = DecodeRecord(canonical, index) with { RangeFramed = true };
            canonical = writer.PrepareMutation(in decoded);
            if (string.Equals(record.RecordKind, GroupRecordKinds.UserMutation, StringComparison.Ordinal))
            {
                var decided = new DateTime(decoded.DecidedUtcTicks, DateTimeKind.Utc);
                var receipt = new GroupIdempotencyRecord(
                    decoded.OperationScope,
                    decoded.OperationId,
                    decoded.OperationFingerprint,
                    decoded.OutcomePayload,
                    GroupRecordKind.UserMutation,
                    decided,
                    decided,
                    decoded.LogIndex,
                    decoded.Term)
                { RoutingKey = decoded.KeyPayload };
                receiptBytes = RangeRetryCheckpoint.Measure(in receipt);
            }
        }

        if (record.EvictedKey != null && canonical.Length > ReplicaTransferOptions.MessageBudgetBytes)
            throw new ServerCallException(FrameStatus.ResourceExhausted, "The eviction record exceeds the replication message budget.");

        var outcome = record.OutcomePayload;
        var identity = new ReplicaOperationIdentity(_groupId, scope, record.OperationId, record.OperationFingerprint);
        var payload = new ReplicaMutationPayload(canonical, outcome, Crc32C.Compute(canonical));
        var routingKey = EntryPolicy.IsDynamic && key != null ? Encoding.UTF8.GetBytes(key) : null;
        var prepared = PreparedReplicaMutation.TakeOwnership(identity, _term, index, payload, routingKey);
        return receiptBytes == 0 ? prepared : prepared with { RangeReceiptBytes = receiptBytes };
    }

    private PreparedReplicaMutation BuildUpdate(
        string operationId,
        string cacheName,
        string key,
        ulong index,
        DateTime now,
        byte[] fingerprint,
        in ReplicaMutationDecisions.ReplicaDecision decision)
    {
        var record = new ReplicaLogRecord(
            index,
            _term,
            operationId,
            cacheName,
            fingerprint,
            GroupRecordKinds.UserMutation,
            cacheName,
            ReadOnlyMemory<byte>.Empty,
            ReplicaMutationKinds.Update,
            ReadOnlyMemory<byte>.Empty,
            decision.Outcome,
            decision.ExpiresUtcTicks,
            now.Ticks,
            0);
        return Build(cacheName, record, index, key, decision.Entry);
    }

    private DateTime DecisionTime(NodeCacheEntry<StoredValue>? current, bool relative = false)
    {
        var now = _clock.GetUtcNow().UtcDateTime;
        if (ExpiryQuorum == null)
            return now;

        ExpiryQuorum.RequireAgreement(current?.ExpiresUtc, now);
        if (!relative)
            return now;

        var start = ExpiryQuorum.RelativeStart(now, _log, _groupId);
        return current?.ExpiresUtc is { } deadline && start >= deadline != now >= deadline
            ? throw ServerOpContract.ExpirationPending(new InvalidOperationException("The deadline crossed during expiration preparation."))
            : start;
    }

    private PreparedReplicaMutation RebuildControl(in FollowerLogEntry entry)
    {
        if (!EntryPolicy.IsDynamic || !EntryPolicy.IsWellFormed(_groupId, in entry))
            throw new InvalidDataException($"Replica log entry {entry.LogIndex} carries an invalid control record.");

        var identity = new ReplicaOperationIdentity(
            _groupId,
            GroupRecordKinds.ControlScope,
            ReplicaLeaderOperationId.Create(entry.Term, entry.LogIndex),
            SHA256.HashData(entry.PayloadSpan));
        var payload = new ReplicaMutationPayload(entry.Payload, ReadOnlyMemory<byte>.Empty, Crc32C.Compute(entry.PayloadSpan));
        return new PreparedReplicaMutation(identity, entry.Term, entry.LogIndex, payload) { IsControlRecord = true };
    }

    private ReplicaLogRecord WithCapacityVictim(ReplicaLogRecord record, string? key, PreparedJournalEntryBase? entry)
    {
        if ((RangeWriter != null || SelectCapacityVictim != null) && key != null && entry != null &&
            (string.Equals(record.MutationKind, ReplicaMutationKinds.Set, StringComparison.Ordinal) ||
             string.Equals(record.MutationKind, ReplicaMutationKinds.TryAdd, StringComparison.Ordinal)))
        {
            var address = new CacheKey(record.CacheName, key);
            var victim = RangeWriter != null ? RangeWriter.SelectVictim(address, InspectGrant) : SelectCapacityVictim!(address);
            record = record with { EvictedKey = victim?.Key };
        }

        return record;
    }

    internal sealed class AtomicRemovalWriter
    {
        private readonly ReplicaMutationFactory _factory;

        internal AtomicRemovalWriter(ReplicaMutationFactory factory)
        {
            _factory = factory;
        }

        internal async ValueTask<PreparedReplicaMutation> PrepareAsync(ReplicaAtomicRemove.Request request, ulong index, CancellationToken token)
        {
            if (_factory.RangeWriter == null)
                throw new ServerCallException(FrameStatus.Unimplemented, "Atomic removals require a dynamic replica group.");
            var now = _factory._clock.GetUtcNow().UtcDateTime;
            var removed = await ReplicaAtomicRemove.CountLiveAsync(_factory._local, request.CacheName, request.Keys, now, _factory.ExpiryQuorum, token).ConfigureAwait(false);
            var record = new ReplicaLogRecord(
                index,
                _factory._term,
                request.OperationId,
                request.CacheName,
                request.Fingerprint,
                GroupRecordKinds.UserMutation,
                request.CacheName,
                Encoding.UTF8.GetBytes(request.Keys[0]),
                ReplicaAtomicRemove.Kind,
                request.Encoded,
                ReplicaAtomicRemove.EncodeRemoved(removed),
                0,
                now.Ticks,
                0)
            { RangeFramed = _factory.EntryPolicy.RangeCluster is not null };
            return _factory.Build(request.CacheName, record, index, request.Keys[0]);
        }
    }
}
