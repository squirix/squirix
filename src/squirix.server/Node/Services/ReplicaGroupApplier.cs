using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Applies the committed entries of one replica group to local memory, densely in log order, and tracks how far they are applied.</summary>
/// <remarks>
/// One instance serves one group for its whole lifetime, so the applied index survives resyncs and coordinator replacement. The leader
/// committer drives the instance of a group this node leads, and the one loop of a follower group drives the instance of that group. Every
/// apply path goes through <see cref="ApplyAsync" />: the commits of the running coordinator (own and late-majority entries alike) and
/// the re-apply of committed entries at start. The callers serialize the applies (the coordinator's commit gate, or the committer
/// gate while no coordinator runs, or the one loop of a follower group); the applied index is published with volatile writes because the applied-index flush reads it
/// outside both gates. An apply executes the effect its record carries and reads no clock. A record that is inconsistent, or cannot
/// be decoded, is never applied: it is logged and counted, the applied index stays, and the failure propagates so that the entry
/// stays pending and later writes are refused.
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaGroupApplier
{
    /// <summary>The largest number of committed entries read from the log in one batch.</summary>
    private const int BatchSize = 1024;

    private readonly AppliedIndexSignal _advanced = new();
    private readonly IRequestCache<StoredValue> _local;
    private readonly IServerLogger _log;
    private readonly ReplicationMetrics? _metrics;
    private readonly string _nodeId;

    /// <summary>The message of the inconsistent record last reported; it names the log index and the reason.</summary>
    private string? _lastReported;

    private RangeServingPrefix? _pendingRangeBase;
    private RangeServingPrefix? _rangePrefix;
    private long _reseeds;

    /// <summary>Whether the applied index was seeded from the durable one; read and written only by the serialized caller of the catch-up.</summary>
    private bool _seeded;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupApplier" /> class.</summary>
    /// <param name="local">Local cache pipeline the entries are applied to.</param>
    /// <param name="log">Logger of the inconsistent records.</param>
    /// <param name="groupId">Identifier of the replica group, the group label of the metric and the diagnostics.</param>
    /// <param name="nodeId">Identifier of this node, the node label of the metric.</param>
    /// <param name="metrics">Replication metrics counting the inconsistent records; nothing is counted when not set.</param>
    internal ReplicaGroupApplier(IRequestCache<StoredValue> local, IServerLogger log, string groupId = "", string nodeId = "", ReplicationMetrics? metrics = null)
    {
        ArgumentNullException.ThrowIfNull(local);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(groupId);
        ArgumentNullException.ThrowIfNull(nodeId);
        _local = local;
        GroupId = groupId;
        _nodeId = nodeId;
        _log = log;
        _metrics = metrics;
    }

    internal RangeActivationRecovery ActivationRecovery { get; } = new();

    /// <summary>Gets the highest log index applied to memory: the seeded durable applied index, then the last entry applied.</summary>
    /// <remarks>Every entry at or below it has returned from its apply, so its cache journal frame is appended.</remarks>
    internal ulong AppliedIndex => _advanced.Index;

    internal CatalogBootstrapProgress? BootstrapProgress { get; init; }

    internal CatalogReplicaState? Catalog { get; set; }

    /// <summary>Gets the lease of the one driver of this applier.</summary>
    /// <remarks>
    /// A committer that leads the group by election holds it for its whole tenure, until its coordinator is disposed; the apply loop and
    /// the follower log maintenance enter their passes without waiting and run them together, and skip a pass during a tenure.
    /// A committer that leads its own group statically never takes it: no apply loop runs for that group.
    /// </remarks>
    internal ReplicaDriverLease DriverLease { get; } = new();

    /// <summary>Gets the identifier of the replica group whose entries this applier applies.</summary>
    internal string GroupId { get; }

    internal INodeLocator? Owners { get; init; }

    internal Guid? RangeCluster { get; init; }

    internal IRangeParticipant? RangeParticipant { get; init; }

    internal RangeServingPrefix? RangePrefix => Volatile.Read(ref _rangePrefix);

    internal AsyncLock ReplayEffectGate { get; } = new();

    internal Guid ReplicaGroup { get; init; }

    /// <summary>Gets how many times a state transfer reset the applied index, which lets the apply loop tell a stopped group that got a new copy.</summary>
    internal long Reseeds => Volatile.Read(ref _reseeds);

    /// <summary>Gets the serving prefix when publication is complete. A tombstone can precede local shutdown.</summary>
    internal RangeServingPrefix? ServingRangePrefix => RangeParticipant is RangeParticipant { MapPublished: false } ? null : RangePrefix;

    /// <summary>Applies the next committed entry to memory and advances the applied index to it.</summary>
    /// <param name="logIndex">The log index of the entry.</param>
    /// <param name="canonicalPayload">The canonical record bytes of the entry.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="groupLog">The local WAL retaining the staged image for a dynamic target.</param>
    /// <param name="term">The enclosing Raft entry term required for range records.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="InvalidOperationException">The entry is not the one after the applied index.</exception>
    /// <exception cref="InvalidDataException">The payload does not decode or the record is inconsistent.</exception>
    /// <remarks>The order and consistency checks run before anything is applied, so an entry out of order or inconsistent never reaches memory.</remarks>
    internal ValueTask ApplyAsync(ulong logIndex, ReadOnlyMemory<byte> canonicalPayload, CancellationToken cancellationToken, IFollowerLog? groupLog = null, ulong term = 0) =>
        ApplyCoreAsync(logIndex, term, canonicalPayload, null, groupLog, 0, cancellationToken);

    /// <summary>Applies the committed entries memory may lack, so it holds every entry through <paramref name="commitIndex" />.</summary>
    /// <param name="log">The group log.</param>
    /// <param name="durableAppliedIndex">
    /// The durable applied index of <paramref name="log" />, which seeds the applied index on the first call and raises it on a later call when it is
    /// higher.
    /// </param>
    /// <param name="commitIndex">The durable commit index of <paramref name="log" />.</param>
    /// <param name="cancellationToken">Cancellation token for reading the log; the applies themselves are not canceled.</param>
    /// <returns>A task that completes when the applied index reaches <paramref name="commitIndex" />.</returns>
    /// <exception cref="InvalidOperationException">The retained committed entries do not reach <paramref name="commitIndex" /> densely.</exception>
    /// <exception cref="InvalidDataException">A committed entry is inconsistent; it and every later one stay unapplied.</exception>
    /// <remarks>
    /// Callers serialize the calls and the applies of one applier. After a restart memory holds at most what the cache journal kept,
    /// which may miss the entries above the durable applied index: they are applied again, in log order, in batches read from the log.
    /// The applied index is seeded only once, so a resync in this process keeps the in-memory index and applies nothing twice. A later
    /// durable applied index above the in-memory one means the log is applied beyond what memory received (for example after a
    /// snapshot install): the index is raised to it and the gap is logged, as memory lacks those entries. The entries belong to no
    /// caller of the current execution, which can carry the idempotency scope of the write that started the committer; that scope would
    /// stamp their frames with a foreign operation id and count them as that RPC's effect, so they are applied on a pool thread started
    /// without the execution context. With no scope to inherit, the apply still marks itself as replicated, so each entry skips the wait
    /// for its own node journal flush instead of holding the committer gate for one flush per entry. Once the outcomes of the group log are
    /// rebuilt, the outcome of each applied entry is recorded in its idempotency state, so a retry that reaches this node with the group
    /// finds it; before the rebuild nothing is recorded, as the rebuild restores the outcome of every committed entry from the log.
    /// </remarks>
    internal async Task CatchUpAsync(IFollowerLog log, ulong durableAppliedIndex, ulong commitIndex, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(log);
        if (RangeCluster is not null && (!_seeded || durableAppliedIndex > AppliedIndex))
        {
            Volatile.Write(ref _rangePrefix, null);
            _pendingRangeBase = null;
            if (RangeParticipant != null)
            {
                log.BindRangeCapture(RangeCluster.Value, RangeParticipant.CaptureForTransfer);
                var prefix = await RangeParticipant.RestoreAsync(log, durableAppliedIndex, cancellationToken).ConfigureAwait(false);
                if (prefix != null && RangeParticipant is RangeParticipant participant)
                {
                    using var replay = await ReplayEffectGate.LockAsync(cancellationToken).ConfigureAwait(false);
                    await participant.ReclaimRecoveredAsync(prefix, cancellationToken).ConfigureAwait(false);
                }

                Volatile.Write(ref _rangePrefix, prefix);
            }
        }

        if (!_seeded)
        {
            _advanced.Notify(durableAppliedIndex);
            _seeded = true;
        }
        else if (durableAppliedIndex > AppliedIndex)
        {
            var from = AppliedIndex;
            _advanced.Notify(durableAppliedIndex);
            ReplicaMaintenanceLog.ReplicaAppliedIndexReseeded(_log, GroupId, from, durableAppliedIndex);
        }

        if (AppliedIndex >= commitIndex)
            return;

        // The flow suppression covers only the start, and must be undone on this thread before the apply is awaited.
        Task reapply;
        if (ExecutionContext.IsFlowSuppressed())
        {
            reapply = StartReapplyAsync(log, commitIndex, cancellationToken);
        }
        else
        {
            using (ExecutionContext.SuppressFlow())
                reapply = StartReapplyAsync(log, commitIndex, cancellationToken);
        }

        await reapply.ConfigureAwait(false);
    }

    /// <summary>Persists the in-memory applied index of the group log once the cache journal holds every applied entry durably.</summary>
    /// <param name="log">The group log.</param>
    /// <param name="durability">The node cache journal whose frames the applies appended.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the durable applied index is at least the in-memory one read at the start.</returns>
    /// <exception cref="InvalidOperationException">The group log refused the applied advance.</exception>
    /// <remarks>
    /// Runs outside the commit gate. Every entry at or below the applied index read here returned from its apply, which appends its
    /// cache journal frame first, so the durability barrier awaited next covers all of them; only then does the log advance its applied
    /// index and release the applied payloads, so a crash never leaves the log claiming an apply the cache journal lost. Nothing is
    /// done while the durable applied index is already there.
    /// </remarks>
    internal async Task FlushAsync(IFollowerLog log, IJournalDurabilityCoordinator durability, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(durability);
        var applied = AppliedIndex;
        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (applied <= status.LastAppliedIndex)
            return;

        var fence = durability is IWalReadySource { ReadyQueue: { } queue } ? queue : durability;
        await fence.AwaitDurabilityCommitAsync(cancellationToken).ConfigureAwait(false);
        var result = await log.AdvanceAppliedAsync(applied, cancellationToken).ConfigureAwait(false);
        if (!result.Success)
            throw new InvalidOperationException($"Local group applied advance was refused: {result.RefusalCode}.");
    }

    /// <summary>Called under the apply driver lease after restoring the cache and policy at the same position.</summary>
    /// <param name="cluster">The cluster identifier.</param>
    /// <param name="configuration">The expected membership configuration.</param>
    /// <param name="applied">The applied log position.</param>
    /// <param name="image">The range image.</param>
    /// <exception cref="InvalidDataException">The image and restored state have different applied indexes.</exception>
    internal void RecoverRangePrefix(Guid cluster, ulong configuration, HandoffLogPosition applied, ReadOnlySpan<byte> image)
    {
        Volatile.Write(ref _rangePrefix, null);
        if (applied.Index != AppliedIndex)
            throw new InvalidDataException("Range ownership precedes or exceeds the restored state.");

        Volatile.Write(ref _rangePrefix, RangeServingPrefix.Recover(cluster, GroupId, configuration, applied, image));
    }

    /// <summary>Rebuilds the uncommitted leader tail, logging and counting an inconsistent record before it refuses the tail.</summary>
    /// <param name="tail">The leader tail read from the owned log.</param>
    /// <param name="term">The leader's current term.</param>
    /// <param name="rebuilder">Rebuilds the prepared form of each entry from its record.</param>
    /// <returns>The recovered tail, or <see langword="null" /> when the log tail is fully committed.</returns>
    /// <exception cref="InvalidDataException">A tail record is undecodable or inconsistent, so the committer must not start.</exception>
    /// <remarks>Leader-only: a follower group has no coordinator and recovers no tail.</remarks>
    internal ReplicaRecoveredTail? RecoverTail(ReplicaLeaderTail tail, ulong term, IReplicaTailRebuilder rebuilder)
    {
        ArgumentNullException.ThrowIfNull(tail);
        try
        {
            return tail.IsEmpty ? null : new ReplicaRecoveredTail(tail.Entries, term, rebuilder);
        }
        catch (InvalidDataException error)
        {
            ReportInconsistentRecord(error);
            throw;
        }
    }

    /// <summary>Sets the applied index to the index a state transfer installed, in either direction, without logging a gap.</summary>
    /// <param name="index">The index the transferred state is taken at; memory holds exactly the state at it.</param>
    /// <remarks>The caller holds the driver lease, so no apply or catch-up runs; the next catch-up then finds the durable applied index at this one.</remarks>
    internal void ResetTo(ulong index)
    {
        Volatile.Write(ref _rangePrefix, null);
        _pendingRangeBase = null;
        ActivationRecovery.Pending = 0;
        _advanced.Notify(index);
        _seeded = RangeCluster is null;
        _ = Interlocked.Increment(ref _reseeds);
    }

    /// <summary>Waits until the applied index reaches <paramref name="index" />, woken by the apply that gets it there, without polling.</summary>
    /// <param name="index">The log index that must be applied.</param>
    /// <param name="cancellationToken">Cancellation token; its cancellation ends the wait.</param>
    /// <returns>A task that completes once the applied index is at least <paramref name="index" />.</returns>
    /// <exception cref="OperationCanceledException">The token was canceled before the index was applied.</exception>
    /// <remarks>Readers share a signal for their target index. Each completion re-checks the applied index because a state install may reset it.</remarks>
    internal async Task WaitAppliedAsync(ulong index, CancellationToken cancellationToken)
    {
        while (AppliedIndex < index)
            await _advanced.WaitAsync(index, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Builds the outcome a committed record carries, refusing a record of another position.</summary>
    /// <param name="logIndex">The log index of the entry.</param>
    /// <param name="record">The decoded record of the entry.</param>
    /// <param name="trackRoutingKey">Whether the resolved outcome can move with its key.</param>
    /// <returns>The resolved outcome.</returns>
    /// <exception cref="InvalidDataException">The record names another log index or carries no valid decision time.</exception>
    private static GroupIdempotencyRecord BuildOutcome(ulong logIndex, in ReplicaLogRecord record, bool trackRoutingKey) => record.LogIndex == logIndex
        ? ReplicaOutcomeRecovery.OutcomeOf(in record, trackRoutingKey)
        : ThrowHelper.Throw<GroupIdempotencyRecord>(new InvalidDataException($"Replica log entry {logIndex} carries the record of entry {record.LogIndex}."));

    private static bool IsVotingRecord(ulong index, ReadOnlyMemory<byte> payload)
    {
        if (!ReplicaVotingRecordCodec.HasMarker(payload.Span))
            return false;

        var valid = ReplicaVotingRecordCodec.TryDecode(payload.Span, out var configuration) && configuration.Index == index;
        return valid ? true : throw new InvalidDataException($"Replica log entry {index} carries an invalid voting configuration.");
    }

    private static ReplicaVotingRecord? ReadRangeVotingRecord(HandoffLogPosition position, ReadOnlyMemory<byte> payload)
    {
        var entry = new FollowerLogEntry(position.Index, position.Term, payload);
        if (ReplicaEntryPolicy.IsLeaderNoop(in entry))
            return null;

        var valid = ReplicaVotingRecordCodec.TryDecode(payload.Span, out var voting) && voting.Index == position.Index && voting.Term == position.Term;
        return valid ? voting : throw new InvalidDataException("Unsupported or mismatched range data record.");
    }

    /// <summary>Applies the next committed entry to memory, records its outcome when asked to, and advances the applied index to it.</summary>
    /// <param name="logIndex">The log index of the entry.</param>
    /// <param name="term">The enclosing Raft entry term required for range records.</param>
    /// <param name="canonicalPayload">The canonical record bytes of the entry.</param>
    /// <param name="outcomes">The group idempotency state the outcome of the entry is recorded in, or <see langword="null" /> to record none.</param>
    /// <param name="groupLog">The local WAL retaining the staged image for a dynamic target.</param>
    /// <param name="replayThrough">Committed replay boundary, or zero for a live apply.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="InvalidOperationException">The entry is not the one after the applied index.</exception>
    /// <exception cref="InvalidDataException">The payload does not decode, the record is inconsistent, or its outcome cannot be read.</exception>
    /// <remarks>
    /// The outcome is built with the other checks, so a record whose outcome cannot be read never reaches memory, and it is recorded
    /// before the applied index moves past the entry: a retry that finds the entry applied also finds its outcome. The caller has checked
    /// that the outcomes of the group log are rebuilt, which never reverts, so recording the outcome cannot fail after the effect ran.
    /// </remarks>
    private async ValueTask ApplyCoreAsync(
        ulong logIndex,
        ulong term,
        ReadOnlyMemory<byte> canonicalPayload,
        GroupIdempotencyState? outcomes,
        IFollowerLog? groupLog,
        ulong replayThrough,
        CancellationToken cancellationToken)
    {
        var next = AppliedIndex + 1;
        if (logIndex != next)
            throw new InvalidOperationException($"Replica log entry {logIndex} cannot be applied: the next entry to apply is {next}.");

        ReplicaLogRecord record;
        ReplicaEffectKind effect;
        NodeCacheEntry<StoredValue>? entry;
        int? encodedLength;
        GroupIdempotencyRecord outcome = default;
        try
        {
            if (Catalog is { } catalog)
            {
                await catalog.ApplyAsync(logIndex, canonicalPayload, cancellationToken).ConfigureAwait(false);
                _advanced.Notify(logIndex);
                return;
            }

            if (RangeCluster is { } cluster)
            {
                if (RangeRetryRecord.HasMarker(canonicalPayload.Span))
                    outcomes ??= groupLog?.Idempotency;
                await ApplyRangeAsync(cluster, logIndex, term, canonicalPayload, outcomes, replayThrough, cancellationToken).ConfigureAwait(false);
                _advanced.Notify(logIndex);
                return;
            }

            if (IsVotingRecord(logIndex, canonicalPayload))
            {
                _advanced.Notify(logIndex);
                return;
            }

            record = ReplicaLogCodec.DecodeBorrowed(canonicalPayload) ??
                     ThrowHelper.Throw<ReplicaLogRecord>(new InvalidDataException($"Replica log entry {logIndex} carries an undecodable canonical payload."));
            if (record.EvictedKey is { } victim && Owners != null && !string.Equals(Owners.GetOwner(record.CacheName, victim), GroupId, StringComparison.Ordinal))
                throw new InvalidDataException($"Replica log entry {logIndex} evicts a key from another group.");
            effect = ReplicaCacheApplier.Resolve(in record, out entry, out encodedLength);
            if (entry != null && ReplicaGroup != Guid.Empty)
            {
                entry = entry.WithReplicaOrigin(new ReplicaEntryOrigin(ReplicaGroup, logIndex));
                encodedLength = null;
            }

            if (outcomes != null)
                outcome = BuildOutcome(logIndex, in record, false);
        }
        catch (InvalidDataException error)
        {
            ReportInconsistentRecord(error);
            throw;
        }

        // The group log already made the record durable. The node journal flush precedes the durable applied index.
        if (effect != ReplicaEffectKind.NoCacheEffect)
            await ReplicaCacheApplier.ExecuteAsync(_local, record, effect, entry, encodedLength, true, cancellationToken).ConfigureAwait(false);

        outcomes?.RecordCommittedOutcome(in outcome);
        _advanced.Notify(logIndex);
    }

    private RangeServingPrefix ApplyGeometry(Guid cluster, HandoffLogPosition position, ReadOnlySpan<byte> payload)
    {
        var item = RangeGeometryRecord.Decode(payload);
        var participant = RequireParticipant(
            item.Position == position && item.Cluster == cluster && item.Group == ReplicaGroup,
            "Geometry was committed outside its owning prefix.");
        return Services.RangeParticipant.Geometry.ApplyGeometry(participant, item);
    }

    private RangeServingPrefix ApplyGrant(Guid cluster, HandoffLogPosition position, ReadOnlySpan<byte> payload)
    {
        var item = RangeGrantRecord.Decode(payload);
        var participant = RequireParticipant(item.Position == position && item.Cluster == cluster && item.Group == ReplicaGroup, "Grant was committed outside its owning prefix.");
        return participant.ApplyGrant(item);
    }

    private async ValueTask ApplyRangeAsync(
        Guid cluster,
        ulong index,
        ulong term,
        ReadOnlyMemory<byte> payload,
        GroupIdempotencyState? outcomes,
        ulong replayThrough,
        CancellationToken token)
    {
        var position = new HandoffLogPosition(index, term);
        _pendingRangeBase ??= RangePrefix;
        Volatile.Write(ref _rangePrefix, null);
        RangeServingPrefix? next = null;
        if (RangeMutationCodec.HasMarker(payload.Span))
        {
            if (RangeParticipant is not RangeParticipant participant || _pendingRangeBase == null)
                throw new InvalidDataException("A range mutation needs a recovered participant.");

            // A snapshot installation must drain replay that has already checked ownership.
            using var effect = replayThrough == 0 ? default : await ReplayEffectGate.LockAsync(token).ConfigureAwait(false);
            next = await participant.ApplyMutationAsync(new FollowerLogEntry(index, term, payload), _local, outcomes, token, replayThrough).ConfigureAwait(false);
        }
        else if (RangeGrantRecord.HasMarker(payload.Span))
        {
            next = ApplyGrant(cluster, position, payload.Span);
        }
        else if (RangeRetryRecord.HasMarker(payload.Span))
        {
            next = ApplyRetry(cluster, position, payload.Span, outcomes);
        }
        else if (RangeGeometryRecord.HasMarker(payload.Span))
        {
            next = ApplyGeometry(cluster, position, payload.Span);
        }
        else if (ReplicaEntryPolicy.IsRangeTransfer(payload.Span))
        {
            next = await ApplyTransferAsync(cluster, position, payload, replayThrough, token).ConfigureAwait(false);
        }
        else
        {
            var voting = ReadRangeVotingRecord(position, payload);
            if (RangeParticipant != null)
                next = await RangeParticipant.AdvanceAsync(position, voting, token).ConfigureAwait(false);
            if (voting == null)
                BootstrapProgress?.OnLeaderEntry();
        }

        _pendingRangeBase = null;
        Volatile.Write(ref _rangePrefix, next);
    }

    private RangeServingPrefix ApplyRetry(Guid cluster, HandoffLogPosition position, ReadOnlySpan<byte> payload, GroupIdempotencyState? outcomes)
    {
        var item = RangeRetryRecord.Decode(payload);
        var participant = RequireParticipant(item.Cluster == cluster && item.Group == ReplicaGroup, "Receipt collection was committed outside its owning prefix.");
        return Services.RangeParticipant.Retry.ApplyRetryCollection(participant, item, position, outcomes);
    }

    private async ValueTask<RangeServingPrefix?> ApplyTransferAsync(
        Guid cluster,
        HandoffLogPosition position,
        ReadOnlyMemory<byte> payload,
        ulong replayThrough,
        CancellationToken token)
    {
        var record = RangeTransferRecord.Decode(payload.Span);
        var configuration = record.Group == record.Identity.Target ? record.Identity.TargetConfiguration : record.Identity.SourceConfiguration;
        if (record.Position != position || record.Identity.Cluster != cluster || record.Group != ReplicaGroup || _pendingRangeBase == null || RangeParticipant == null)
            throw new InvalidDataException("A committed range transfer lacks a matching participant and recovered boundary.");

        var replay = _pendingRangeBase.ForkReplay();
        if (replay.Last.Index != AppliedIndex || !_pendingRangeBase.Matches(cluster, ReplicaGroup, configuration, replay.Last))
            throw new InvalidDataException("A committed transfer does not follow the applied configuration.");

        replay.Append(payload.Span, position);
        using var effect = record.Step is RangeTransferStep.Activate or RangeTransferStep.Retire ? await ReplayEffectGate.LockAsync(token).ConfigureAwait(false) : default;
        var next = await RangeParticipant.ApplyAsync(record, token, replayThrough).ConfigureAwait(false);
        var matches = next?.Matches(cluster, ReplicaGroup, configuration, position) == true &&
                      next.ForkReplay().Latest(record.Identity.Attempt) == replay.Latest(record.Identity.Attempt);
        if (!matches)
            throw new InvalidDataException("The applied range prefix does not include the committed transition.");

        if (record.Step == RangeTransferStep.Activate)
            ActivationRecovery.Pending = position.Index;
        return next;
    }

    private async Task ReapplyCoreAsync(IFollowerLog log, ulong commitIndex, CancellationToken cancellationToken)
    {
        // Read once before any effect: the rebuild never reverts, so once the effect of an entry ran its outcome stays recordable. Before
        // the rebuild every entry applied here is still on the log, and the rebuild restores its outcome. The driver of this applier never
        // runs the rebuild and the catch-up of the group at the same time.
        var outcomes = log.Idempotency.OutcomesRebuilt ? log.Idempotency : null;

        while (AppliedIndex < commitIndex)
        {
            var batch = await log.GetCommittedEntriesAsync(AppliedIndex, BatchSize, cancellationToken).ConfigureAwait(false);
            if (batch.Count == 0)
                throw new InvalidOperationException($"The group log retains no entry {AppliedIndex + 1} to apply through its commit index {commitIndex}.");

            for (var i = 0; i < batch.Count; i++)
            {
                var entry = batch[i];
                if (entry.LogIndex > commitIndex)
                    break;

                await ApplyCoreAsync(entry.LogIndex, entry.Term, entry.Payload, outcomes, log, commitIndex, CancellationToken.None).ConfigureAwait(false);

                // A previous leader may have appended this control and lost authority before applying it.
                // Only successful replay of that exact entry can discharge its outstanding pin.
                if (ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan))
                {
                    _ = log.Idempotency.TryReleaseUnresolved(
                        GroupRecordKinds.ControlScope,
                        ReplicaLeaderOperationId.Create(entry.Term, entry.LogIndex),
                        entry.LogIndex,
                        entry.Term,
                        GroupRecordKind.Control);
                }
            }
        }
    }

    /// <summary>Logs and counts a log record that was refused as inconsistent.</summary>
    /// <param name="error">Why the record was refused; it names the log index.</param>
    /// <remarks>
    /// The same record is refused on every attempt (each write, each readiness pass, each restart step), so it is reported only when it
    /// differs from the last one reported: the count and the log follow records, not attempts.
    /// </remarks>
    private void ReportInconsistentRecord(InvalidDataException error)
    {
        if (string.Equals(Interlocked.Exchange(ref _lastReported, error.Message), error.Message, StringComparison.Ordinal))
            return;

        ReplicaCommitLog.ReplicaInconsistentRecord(_log, GroupId, error);
        _metrics?.ReportInconsistentRecord(_nodeId, GroupId);
    }

    private RangeParticipant RequireParticipant(bool ownsRecord, string message)
    {
        var valid = ownsRecord && _pendingRangeBase != null && _pendingRangeBase.Image.Applied.Index == AppliedIndex;
        return valid && RangeParticipant is RangeParticipant participant ? participant : throw new InvalidDataException(message);
    }

    private Task StartReapplyAsync(IFollowerLog log, ulong commitIndex, CancellationToken cancellationToken) => Task.Factory.StartNew(
        static state => state is Reapply reapply
            ? reapply.Applier.ReapplyCoreAsync(reapply.Log, reapply.CommitIndex, reapply.CancellationToken)
            : throw new InvalidOperationException("The reapply was started without its state."),
        new Reapply(this, log, commitIndex, cancellationToken),
        CancellationToken.None,
        TaskCreationOptions.DenyChildAttach,
        TaskScheduler.Default).Unwrap();

    [Immutable]
    private sealed record Reapply(ReplicaGroupApplier Applier, IFollowerLog Log, ulong CommitIndex, CancellationToken CancellationToken);
}
