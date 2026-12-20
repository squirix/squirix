using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Rebuilds the idempotency outcomes of the committed group log entries that no snapshot carries.</summary>
/// <remarks>
/// A group snapshot carries the outcomes of the entries it covers; the outcomes of the committed entries above it lived only in memory.
/// Every committed record carries the outcome the leader decided, so after a restart the owner restores them from its log and a retry of
/// an operation committed before the restart replays its outcome instead of running again.
/// </remarks>
internal static class ReplicaOutcomeRecovery
{
    /// <summary>Restores the outcomes of the newest committed entries retained in <paramref name="log" />.</summary>
    /// <param name="log">The owned group log, opened.</param>
    /// <param name="clock">The clock the decision times are read against.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="trackRoutingKey">Whether to retain the key for moves.</param>
    /// <returns>The number of outcomes restored.</returns>
    /// <exception cref="InvalidDataException">A retained committed record cannot be read back.</exception>
    /// <remarks>
    ///     <para>
    ///     The entries are read back from disk one at a time, applied or not, newest first, until as many client outcomes as the idempotency store holds were read:
    ///     the pinned recovered tail keeps its places, and the newest log outcomes take what is left: an outcome a snapshot restored is
    ///     displaced by a newer log outcome when the store is full, and replaced by a newer outcome of its identity. The read stops at the
    ///     first outcome that finds no older one to displace.
    ///     </para>
    ///     <para>
    ///     The age of an outcome is measured from the leader time of its decision on the wall clock, the only clock that spans a restart;
    ///     outcomes past retention are skipped. The decision precedes the commit, by at most the commit budget unless a late majority
    ///     committed the entry, so a rebuilt outcome may leave its window that much sooner than it would have without the restart.
    ///     </para>
    ///     <para>
    ///     Dynamic recovery scans the retained suffix for discarded operation identities. For other groups the read stops at the first entry decided at least the retention plus <see cref="PolicyOptions.RfIdempotencyClockSkewAllowance" /> ago: no
    ///     outcome of it or of an older entry can be restored, so a log that retains hours of entries is not read back for an outcome table
    ///     that holds seconds. The allowance keeps the read going past entries between the retention and the stop, whose decision times a
    ///     leader with a skewed clock may have stamped out of order with younger entries below them.
    ///     </para>
    /// </remarks>
    internal static async Task<int> RestoreAsync(IFollowerLog log, TimeProvider clock, CancellationToken cancellationToken, bool trackRoutingKey = false)
    {
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(clock);
        var idempotency = log.Idempotency;
        idempotency.Expire();
        idempotency.BeginOutcomeRebuild();
        var now = clock.GetUtcNow().UtcDateTime;
        var retention = idempotency.Retention;
        var skew = PolicyOptions.RfIdempotencyClockSkewAllowance;
        var readHorizon = retention > TimeSpan.MaxValue - skew ? TimeSpan.MaxValue : retention + skew;
        var rebuild = new OutcomeRebuild(idempotency, now, retention, readHorizon, trackRoutingKey);
        _ = await log.VisitRecentCommittedAsync(int.MaxValue, rebuild.Visit, cancellationToken).ConfigureAwait(false);

        var imported = 0;
        if (trackRoutingKey && !idempotency.OutcomesRebuilt)
            imported = await RestoreImportedAsync(log, now, cancellationToken).ConfigureAwait(false);

        idempotency.MarkOutcomesRebuilt();
        return rebuild.Restored + imported;
    }

    /// <summary>Builds the resolved outcome a committed record carries, aged from the leader time of its decision.</summary>
    /// <param name="decoded">The decoded record of a committed entry.</param>
    /// <param name="trackRoutingKey">Whether to retain the key for moves.</param>
    /// <returns>The resolved record, whose creation and resolution times are the decision time.</returns>
    /// <exception cref="InvalidDataException">The record carries no valid decision time.</exception>
    internal static GroupIdempotencyRecord OutcomeOf(in ReplicaLogRecord decoded, bool trackRoutingKey = false)
    {
        var decidedUtc = ReadDecisionTime(in decoded);
        return CopyOutcome(in decoded, GroupRecordKinds.FromScope(decoded.OperationScope), decidedUtc, trackRoutingKey);
    }

    private static async Task<int> RestoreImportedAsync(IFollowerLog log, DateTime now, CancellationToken token)
    {
        var count = 0;
        var activations = await log.ReadAppliedActivationsAsync(token).ConfigureAwait(false);
        foreach (var (position, stage) in activations)
        {
            var reader = new ReplicaHandoffImageReader(log, stage);
            while (await reader.ReadAsync(token).ConfigureAwait(false) is { } item)
            {
                if (item.Floor is { } floor)
                    log.Idempotency.Floors.Advance(stage.Intent.Slot, floor);

                if (item.Outcome is not { } outcome)
                    continue;

                var record = ReplicaTargetActivation.AtTarget(in outcome, position);
                var age = now - record.ResolvedUtc!.Value;
                if (log.Idempotency.RestoreOutcome(in record, age) == GroupOutcomeRestoreResult.Restored)
                    count++;
            }
        }

        return count;
    }

    private static GroupIdempotencyRecord CopyOutcome(in ReplicaLogRecord decoded, GroupRecordKind kind, DateTime decidedUtc, bool trackRoutingKey)
    {
        return new GroupIdempotencyRecord(
            decoded.OperationScope,
            decoded.OperationId,
            decoded.OperationFingerprint.ToArray(),
            decoded.OutcomePayload.ToArray(),
            kind,
            decidedUtc,
            decidedUtc,
            decoded.LogIndex,
            decoded.Term)
        {
            RoutingKey = trackRoutingKey ? decoded.KeyPayload.ToArray() : default,
        };
    }

    private static DateTime ReadDecisionTime(in ReplicaLogRecord decoded) =>
        WireBounds.IsUtcTicks(decoded.DecidedUtcTicks)
            ? new DateTime(decoded.DecidedUtcTicks, DateTimeKind.Utc)
            : throw new InvalidDataException($"Committed group log entry {decoded.LogIndex} does not carry a readable decision time.");

    /// <summary>Visits committed records newest first until no older client outcome can be retained.</summary>
    private sealed class OutcomeRebuild
    {
        private readonly GroupIdempotencyState _state;
        private readonly DateTime _now;
        private readonly TimeSpan _retention;
        private readonly TimeSpan _readHorizon;
        private readonly bool _trackRoutingKey;
        private int _clientOutcomes;

        internal OutcomeRebuild(GroupIdempotencyState state, DateTime now, TimeSpan retention, TimeSpan readHorizon, bool trackRoutingKey)
        {
            _state = state;
            _now = now;
            _retention = retention;
            _readHorizon = readHorizon;
            _trackRoutingKey = trackRoutingKey;
        }

        internal int Restored { get; private set; }

        internal bool Visit(ulong logIndex, ulong term, ReadOnlyMemory<byte> payload)
        {
            if (ReplicaVotingRecordCodec.HasMarker(payload.Span))
                return ValidateVotingRecord(logIndex, term, payload.Span);

            if (RangeGrantRecord.HasMarker(payload.Span))
            {
                var grant = RangeGrantRecord.Decode(payload.Span);
                return grant.Position.Index == logIndex && grant.Position.Term == term
                    ? true
                    : throw new InvalidDataException("A committed grant has a different log position.");
            }

            if (RangeRetryRecord.HasMarker(payload.Span))
            {
                var collection = RangeRetryRecord.Decode(payload.Span);
                return collection.Position.Index == logIndex && collection.Position.Term == term
                    ? true
                    : throw new InvalidDataException("A committed receipt collection has a different log position.");
            }

            if (RangeGeometryRecord.HasMarker(payload.Span))
            {
                var geometry = RangeGeometryRecord.Decode(payload.Span);
                return geometry.Position.Index == logIndex && geometry.Position.Term == term
                    ? true
                    : throw new InvalidDataException("A committed geometry record has a different log position.");
            }

            if (ReplicaEntryPolicy.IsRangeTransfer(payload.Span))
            {
                var record = RangeTransferRecord.Decode(payload.Span);
                return record.Position.Index == logIndex && record.Position.Term == term
                    ? true
                    : throw new InvalidDataException("A committed range transfer has a different log position.");
            }

            if (ReplicaSourceHandoffCodec.HasMarker(payload.Span))
            {
                return ReplicaSourceHandoffCodec.TryDecode(payload.Span, logIndex, term, out _)
                    ? true
                    : throw new InvalidDataException("A durable source handoff command is inconsistent.");
            }

            if (ReplicaTargetStageCodec.HasMarker(payload.Span))
            {
                return ReplicaTargetStageCodec.TryDecode(payload.Span, logIndex, term, out _)
                    ? true
                    : throw new InvalidDataException("A durable target staging command is inconsistent.");
            }

            var decoded = DecodeCommitted(logIndex, term, payload);
            return RestoreRecord(in decoded);
        }

        private static bool ValidateVotingRecord(ulong index, ulong term, ReadOnlySpan<byte> payload) =>
            ReplicaVotingRecordCodec.TryDecode(payload, out var configuration) && configuration.Index == index && configuration.Term == term
                ? true
                : throw new InvalidDataException($"Committed replica log entry {index} carries an invalid voting configuration.");

        private static ReplicaLogRecord DecodeCommitted(ulong logIndex, ulong term, ReadOnlyMemory<byte> payload) =>
            RangeMutationCodec.ReadData(new FollowerLogEntry(logIndex, term, payload)) is { } decoded && decoded.LogIndex == logIndex && decoded.Term == term
                ? decoded
                : throw new InvalidDataException($"Committed group log entry {logIndex} does not carry a readable record of its position.");

        private bool RestoreRecord(in ReplicaLogRecord decoded)
        {
            var decidedUtc = ReadDecisionTime(in decoded);
            var age = _now - decidedUtc;
            if (age >= _readHorizon && !_trackRoutingKey)
                return false;

            var kind = GroupRecordKinds.FromScope(decoded.OperationScope);
            if (kind is GroupRecordKind.Expiration or GroupRecordKind.LeaderTerm)
                return true;

            var outcomeAge = age > TimeSpan.Zero ? age : TimeSpan.Zero;

            // A rolled-back clock destroys the time ordering of the suffix. Account for every omitted dynamic identity.
            if (_trackRoutingKey && (_clientOutcomes >= _state.Capacity || outcomeAge >= _retention))
            {
                _state.Floors.Observe(decoded.OperationId, decoded.KeyPayload.Span);
                return true;
            }

            if (_retention != TimeSpan.MaxValue && outcomeAge >= _retention && !_state.OutcomesRebuilt)
                return ++_clientOutcomes < _state.Capacity;

            var record = CopyOutcome(in decoded, kind, decidedUtc, _trackRoutingKey);
            var result = _state.RestoreOutcome(in record, outcomeAge);
            if (result == GroupOutcomeRestoreResult.Restored)
                Restored++;

            // Full at this index: no resolved outcome older than it remains, so the older frames would only be read to be refused.
            return (result != GroupOutcomeRestoreResult.Full && ++_clientOutcomes < _state.Capacity) || _trackRoutingKey;
        }
    }
}
