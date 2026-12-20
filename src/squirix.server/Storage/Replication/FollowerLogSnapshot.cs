using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Replication;

/// <summary>Snapshot creation, installation, and compaction for a follower log.</summary>
internal static class FollowerLogSnapshot
{
    internal static GroupSnapshot BuildSnapshot(FollowerLogJournal journal, IFollowerLogContext owner, ulong lastIncludedIndex)
    {
        if (!journal.EntryOffsets.TryGetValue(lastIncludedIndex, out var location))
            return BuildSnapshotFromBaseline(journal, owner, lastIncludedIndex);

        // The two adjacent ulong arguments are LastIncludedIndex and CommitIndex, in declaration order; both
        // equal the snapshot boundary for a freshly created snapshot.
        var outcomes = owner.Idempotency.ExportResolved(out var capturedUtc, lastIncludedIndex);
        return new GroupSnapshot(
            owner.GroupId,
            owner.Meta.TopologyFingerprint,
            owner.Meta.ConfigurationGeneration,
            location.Term,
            lastIncludedIndex,
            lastIncludedIndex,
            outcomes,
            capturedUtc)
        {
            VotingConfiguration = journal.Voting.At(lastIncludedIndex),
            OperationFloorImage = owner.Idempotency.Floors.Capture(),
            SourceFenceImage = CaptureSourceFences(journal, lastIncludedIndex),
            TargetStageImage = CaptureTargetStages(journal, lastIncludedIndex),
        };
    }

    /// <summary>Captures the durable prefix and its offsets while the log gate is held.</summary>
    /// <param name="journal">The group journal.</param>
    /// <param name="owner">The owning log.</param>
    /// <param name="index">The durable applied index.</param>
    /// <returns>The capture or a refusal.</returns>
    internal static (GroupCompactionOutcome Outcome, GroupSnapshotCompaction? Capture) CaptureCompaction(FollowerLogJournal journal, IFollowerLogContext owner, ulong index)
    {
        var eligible = index != 0UL && index == owner.Meta.LastAppliedIndex && index <= owner.Meta.CommitIndex && index <= owner.LastLogIndex &&
                       index >= journal.SnapshotBaseline.LastIncludedIndex;
        if (!eligible || journal.TargetStages.Pins(index))
            return (GroupCompactionOutcome.NotReady, null);

        if (owner.Idempotency.HasUnresolvedThrough(index))
            return (GroupCompactionOutcome.UnresolvedOutcome, null);

        var previous = journal.SnapshotBaseline.LastIncludedIndex;
        var start = owner.LogLength;
        if (previous < owner.LastLogIndex)
        {
            if (!journal.TryGetEntryOffset(previous + 1UL, out var first))
                return (GroupCompactionOutcome.NotReady, null);

            start = first.Offset;
        }

        var afterSnapshot = index == owner.LastLogIndex ? owner.LogLength : journal.EntryOffsets[index + 1UL].Offset;
        var removedBytes = start - GroupLogSlots.HeaderSize;
        var image = journal.RangeCluster is { } cluster
            ? CaptureRange(journal, owner, index, cluster)
            : BuildSnapshot(journal, owner, index);
        if (image == null)
            return (GroupCompactionOutcome.NotReady, null);

        var snapshot = image.Value with
        {
            WalPosition = (journal.LogGeneration, afterSnapshot, removedBytes > 0 ? afterSnapshot - removedBytes : 0L,
                index > previous ? journal.EntryOffsets[index].Offset - removedBytes : 0L, 0UL),
        };

        return (GroupCompactionOutcome.Compacted, new GroupSnapshotCompaction(snapshot, previous, start, owner.Meta.CurrentTerm));
    }

    internal static GroupSnapshot? CaptureRange(FollowerLogJournal journal, IFollowerLogContext owner, ulong index, Guid cluster, bool forTransfer = false)
    {
        var capture = Volatile.Read(ref journal.RangeCapture);
        if (capture == null || journal.Voting.At(index) is not { } voting)
            return null;

        var bytes = capture(index);
        if (bytes.IsEmpty)
            return null;

        var stable = bytes.ToArray();
        var image = RangeGroupImage.Unpack(stable);
        var term = journal.EntryOffsets.TryGetValue(index, out var location) ? location.Term : journal.SnapshotBaseline.LastIncludedTerm;
        if (image.Cluster != cluster || image.Group.ToString("N") != owner.GroupId || image.Applied.Index != index ||
            image.Applied.Term != term || image.Configuration != voting.Index ||
            (forTransfer ? image.Restore().BlocksTransfer(index) : image.Restore().Pins(index)))
            return null;

        var receipts = new Dictionary<(string Scope, string Id), GroupIdempotencyRecord>();
        foreach (var receipt in image.Receipts)
            receipts.Add((receipt.OperationScope, receipt.OperationId), receipt);

        var outcomes = owner.Idempotency.ExportResolved(out var captured, index);
        foreach (var outcome in outcomes)
        {
            if (!receipts.TryGetValue((outcome.OperationScope, outcome.OperationId), out var retained) ||
                retained.LogIndex != outcome.LogIndex || retained.Term != outcome.Term || retained.Kind != outcome.Kind ||
                !retained.OperationFingerprint.Span.SequenceEqual(outcome.OperationFingerprint.Span) ||
                !retained.OutcomePayload.Span.SequenceEqual(outcome.OutcomePayload.Span) ||
                !retained.RoutingKey.Span.SequenceEqual(outcome.RoutingKey.Span))
                return null;
        }

        return new GroupSnapshot(owner.GroupId, owner.Meta.TopologyFingerprint, owner.Meta.ConfigurationGeneration, term, index, index, [], captured)
        {
            VotingConfiguration = voting,
            RangeImage = stable,
        };
    }

    /// <summary>Publishes a prepared generation and preserves the current tail, including frames appended during preparation.</summary>
    /// <param name="journal">The group journal.</param>
    /// <param name="owner">The owning log.</param>
    /// <param name="capture">The captured durable boundary.</param>
    /// <param name="prepared">The verified generation for that boundary.</param>
    /// <param name="cancellationToken">The cancellation token before publication.</param>
    /// <returns>The compaction outcome.</returns>
    internal static async Task<GroupCompactionOutcome> CompactPreparedAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        GroupSnapshotCompaction capture,
        GroupSnapshotCheckpointStore.PreparedSnapshot prepared,
        CancellationToken cancellationToken)
    {
        var snapshot = prepared.Snapshot;
        if (capture.CurrentTerm != owner.Meta.CurrentTerm || capture.PreviousIndex != journal.SnapshotBaseline.LastIncludedIndex ||
            snapshot.WalPosition.Generation != journal.LogGeneration || RefuseCompactionSnapshot(owner, journal, in snapshot) != null ||
            !HasPreparedWal(journal, in capture, prepared.Pointer.Generation))
            return GroupCompactionOutcome.NotReady;

        if (owner.Idempotency.HasUnresolvedThrough(snapshot.LastIncludedIndex))
            return GroupCompactionOutcome.UnresolvedOutcome;

        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            return journal.Snapshot.TryPublishPrepared(prepared)
                ? await CompleteCompactionAsync(journal, owner, capture, snapshot, CancellationToken.None, prepared.Pointer.Generation).ConfigureAwait(false)
                : GroupCompactionOutcome.NotReady;
        }
        catch
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw;
        }
    }

    /// <summary>Publishes a snapshot through <paramref name="index" /> and compacts the log prefix it covers.</summary>
    /// <param name="journal">The paired in-memory journal state.</param>
    /// <param name="owner">The log being compacted.</param>
    /// <param name="index">The index to compact through.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The compaction outcome.</returns>
    /// <remarks>
    /// Runs under the log gate. Every refusal happens before anything durable changes and leaves readiness untouched: only a prefix
    /// that is committed and applied is compacted, and never while an entry of it still has an unresolved idempotency outcome, which
    /// the snapshot cannot carry. The index is the durable applied index; the commit index may be higher, and every frame above the
    /// index, committed or not, stays in the log as the retained tail, which must hold every index through the last one. The snapshot
    /// is published before the compaction core rewrites the log, so a crash between the two recovers from the snapshot plus the old log.
    /// </remarks>
    internal static async Task<GroupCompactionOutcome> CompactThroughAsync(FollowerLogJournal journal, IFollowerLogContext owner, ulong index, CancellationToken cancellationToken)
    {
        var (outcome, capture) = CaptureCompaction(journal, owner, index);
        if (capture is not { } plan)
            return outcome;

        GroupSnapshot? verified;
        try
        {
            verified = await PublishOrFailReadinessAsync(journal, owner, plan.Snapshot, cancellationToken, plan.PreviousIndex).ConfigureAwait(false);
        }
        catch (GroupSnapshotTooLargeException)
        {
            return GroupCompactionOutcome.SnapshotTooLarge;
        }

        return await CompleteCompactionAsync(journal, owner, plan, verified, cancellationToken).ConfigureAwait(false);
    }

    internal static async Task<GroupSnapshotCheckpointStore.PreparedSnapshot?> PrepareCompactionAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        AsyncLock gate,
        GroupSnapshotCompaction capture,
        CancellationToken cancellationToken)
    {
        var prepared = await journal.Snapshot.PrepareAsync(capture.Snapshot, capture.PreviousIndex, cancellationToken).ConfigureAwait(false);
        if (prepared == null || capture.RetainedOffset == GroupLogSlots.HeaderSize)
            return prepared;

        try
        {
            if (await StageCompactionWalAsync(journal, owner, gate, capture, prepared.Pointer.Generation, cancellationToken).ConfigureAwait(false))
                return prepared;
        }
        catch
        {
            prepared.Dispose();
            throw;
        }

        prepared.Dispose();
        return null;
    }

    /// <summary>Publishes a snapshot, failing the readiness of the log when the store cannot tell whether the new snapshot became durable.</summary>
    /// <param name="journal">The paired in-memory journal state.</param>
    /// <param name="owner">The owning log, whose readiness fails.</param>
    /// <param name="snapshot">The snapshot to publish.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="previousIndex">The expected fallback boundary for local compaction, or null for installation.</param>
    /// <returns>The verified snapshot when available.</returns>
    /// <remarks>
    /// A snapshot too large, or a cancellation, leaves the previous snapshot in force and is rethrown as is. Any other failure may have left the new
    /// snapshot durable while the in-memory baseline trails it, so the log is never surfaced as ready afterwards.
    /// </remarks>
    internal static async Task<GroupSnapshot?> PublishOrFailReadinessAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        GroupSnapshot snapshot,
        CancellationToken cancellationToken,
        ulong? previousIndex = null)
    {
        try
        {
            if (previousIndex != null)
                return await journal.Snapshot.PublishVerifiedAsync(snapshot, cancellationToken, previousIndex).ConfigureAwait(false);

            await journal.Snapshot.PublishAsync(snapshot, cancellationToken).ConfigureAwait(false);
            return null;
        }
        catch (Exception ex) when (ex is not (GroupSnapshotTooLargeException or OperationCanceledException))
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw;
        }
    }

    /// <summary>
    /// Returns the topology-mismatch refusal when the snapshot's topology fingerprint or configuration generation
    /// conflicts with the durable metadata; an empty durable fingerprint adopts the snapshot's fingerprint and never
    /// conflicts. Returns <see langword="null" /> when the snapshot is compatible.
    /// </summary>
    /// <param name="owner">They log the snapshot targets.</param>
    /// <param name="snapshot">The snapshot to validate.</param>
    /// <returns>The <see cref="FollowerLogRefusal.TopologyMismatch" /> marker, or <see langword="null" />.</returns>
    internal static string? SnapshotTopologyMismatch(IFollowerLogContext owner, in GroupSnapshot snapshot)
    {
        var memory = owner.Meta.TopologyFingerprint;
        return (!memory.IsEmpty && !memory.Span.SequenceEqual(snapshot.TopologyFingerprint.Span)) || snapshot.ConfigurationGeneration < owner.Meta.ConfigurationGeneration
            ? FollowerLogRefusal.TopologyMismatch
            : null;
    }

    private static ReadOnlyMemory<byte> CaptureTargetStages(FollowerLogJournal journal, ulong through)
    {
        var stages = journal.TargetStages.At(through);
        return stages.IsEmpty ? default : ReplicaTargetStageCheckpoint.Pack(stages);
    }

    private static ReadOnlyMemory<byte> CaptureSourceFences(FollowerLogJournal journal, ulong through)
    {
        var fences = journal.SourceHandoff.At(through);
        return fences.IsEmpty ? default : ReplicaSourceHandoffCodec.Pack(fences);
    }

    private static GroupSnapshot BuildSnapshotFromBaseline(FollowerLogJournal journal, IFollowerLogContext owner, ulong lastIncludedIndex)
    {
        // The covered index may be the snapshot base itself, whose frame was already compacted away.
        if (journal.SnapshotBaseline.LastIncludedIndex == 0UL || lastIncludedIndex != journal.SnapshotBaseline.LastIncludedIndex)
            throw new InvalidOperationException($"Replica group '{owner.GroupId}' cannot snapshot from a missing index '{lastIncludedIndex}'.");

        var outcomes = owner.Idempotency.ExportResolved(out var capturedUtc, lastIncludedIndex);
        return new GroupSnapshot(
            owner.GroupId,
            owner.Meta.TopologyFingerprint,
            owner.Meta.ConfigurationGeneration,
            journal.SnapshotBaseline.LastIncludedTerm,
            lastIncludedIndex,
            lastIncludedIndex,
            outcomes,
            capturedUtc)
        {
            VotingConfiguration = journal.Voting.At(lastIncludedIndex),
            OperationFloorImage = owner.Idempotency.Floors.Capture(),
            SourceFenceImage = CaptureSourceFences(journal, lastIncludedIndex),
            TargetStageImage = CaptureTargetStages(journal, lastIncludedIndex),
        };
    }

    private static async Task<GroupCompactionResult> CompactAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        (long Offset, ulong FirstIndex) retained,
        GroupSnapshot? verified,
        Guid preparedWal,
        CancellationToken cancellationToken)
    {
        if (verified == null && !journal.Snapshot.SnapshotExists)
            return new GroupCompactionResult(false, null, FollowerLogRefusal.NotReady);

        var snapshot = verified ?? await journal.Snapshot.ReadPublishedAsync(cancellationToken).ConfigureAwait(false);
        if (snapshot == null)
            return new GroupCompactionResult(false, null, FollowerLogRefusal.NotReady);

        var snapshotValue = snapshot.Value;
        if (RefuseCompactionSnapshot(owner, journal, in snapshotValue) is { } refusal)
            return new GroupCompactionResult(false, null, refusal);

        journal.AdvanceBaseline(SnapshotBaseline.From(in snapshotValue));
        var removedBytes = retained.Offset - GroupLogSlots.HeaderSize;
        await RetainWalAsync(journal, owner, retained, removedBytes, snapshotValue, preparedWal, cancellationToken).ConfigureAwait(false);

        RestoreCompactionIdempotency(owner, in snapshotValue);
        return new GroupCompactionResult(true, journal.Snapshot.SnapshotPath, string.Empty);
    }

    private static async Task<GroupCompactionOutcome> CompleteCompactionAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        GroupSnapshotCompaction capture,
        GroupSnapshot? verified,
        CancellationToken cancellationToken,
        Guid preparedWal = default)
    {
        var snapshot = capture.Snapshot;
        owner.RestoreBaseline(SnapshotBaseline.From(in snapshot));
        var compacted = await CompactAsync(journal, owner, (capture.RetainedOffset, capture.PreviousIndex + 1UL), verified, preparedWal, cancellationToken).ConfigureAwait(false);
        return compacted.Success ? GroupCompactionOutcome.Compacted : GroupCompactionOutcome.NotReady;
    }

    private static bool HasPreparedWal(FollowerLogJournal journal, in GroupSnapshotCompaction capture, Guid snapshot) => capture.RetainedOffset == GroupLogSlots.HeaderSize ||
        (journal.PreparedWal.Snapshot == snapshot && journal.PreparedWal.Copy is { IsCompletedSuccessfully: true });

    private static string? RefuseCompactionSnapshot(IFollowerLogContext owner, FollowerLogJournal journal, in GroupSnapshot snapshot)
    {
        return RefuseWatermarkMismatch(owner, snapshot.LastIncludedIndex) ??
               RefuseIdentityMismatch(owner, in snapshot) ?? RefuseTermMismatch(journal, snapshot.LastIncludedIndex, in snapshot);
    }

    /// <summary>
    /// Validate the published snapshot's identity and topology against the durable local state before any
    /// destructive rewrite. A snapshot that diverges from the replica must not be used to truncate the durable
    /// prefix; the suffix must instead survive as a replicable tail.
    /// </summary>
    /// <param name="owner">The local follower log context.</param>
    /// <param name="snapshot">The published snapshot to validate.</param>
    /// <returns>A refusal reason if the identity or topology differs, otherwise <see langword="null" />.</returns>
    private static string? RefuseIdentityMismatch(IFollowerLogContext owner, in GroupSnapshot snapshot) => !string.Equals(snapshot.GroupId, owner.GroupId, StringComparison.Ordinal)
        ? FollowerLogRefusal.NotMember
        : SnapshotTopologyMismatch(owner, in snapshot);

    private static string? RefuseTermMismatch(FollowerLogJournal journal, ulong included, in GroupSnapshot snapshot) =>
        journal.EntryOffsets.TryGetValue(included, out var boundary) && boundary.Term != snapshot.LastIncludedTerm ? FollowerLogRefusal.LogMismatch : null;

    private static string? RefuseWatermarkMismatch(IFollowerLogContext owner, ulong included)
    {
        // The durable prefix is dropped only through a committed index the published snapshot covers; committed entries above it stay
        // in the retained tail.
        // Frames in (included, LastAppliedIndex] were released from `Entries` by PruneAppliedEntries, so the
        // retained tail cannot reproduce them. Compacting here would drop committed frames the snapshot does
        // not cover and leave a committed gap for recovery.
        return included == 0UL || included > owner.Meta.CommitIndex || included > owner.LastLogIndex || included > owner.Meta.LastAppliedIndex || included < owner.Meta.LastAppliedIndex
            ? FollowerLogRefusal.NotReady
            : null;
    }

    private static void RestoreCompactionIdempotency(IFollowerLogContext owner, in GroupSnapshot snapshot)
    {
        // The discarded prefix is now owned by the snapshot, which exports only resolved outcomes; any remaining
        // record at or below the included index has lost its durable journal frame and must be released, while records
        // carried by the retained tail stay authoritative. The restore is never refused for the idempotency capacity,
        // so outcomes recorded while the snapshot was published cannot fail the log here.
        try
        {
            var range = snapshot.RangeImage.IsEmpty ? null : RangeGroupImage.Unpack(snapshot.RangeImage.Span);
            owner.Idempotency.RestoreFromSnapshot(range?.Receipts ?? snapshot.CommittedOutcomes, snapshot.CapturedUtc, snapshot.LastIncludedIndex, owner.LastLogIndex);
            if (range == null)
                owner.Idempotency.Floors.Merge(snapshot.OperationFloorImage.Span);
        }
        catch
        {
            // A failed idempotency restore leaves the in-memory map holding discarded-prefix records whose
            // journal frames no longer exist; mark the log failed so it is never surfaced as Ready.
            owner.Readiness = FollowerLogReadiness.Failed;
            throw;
        }
    }

    private static async Task RetainWalAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        (long Offset, ulong FirstIndex) retained,
        long removedBytes,
        GroupSnapshot snapshot,
        Guid preparedWal,
        CancellationToken cancellationToken)
    {
        try
        {
            if (removedBytes == 0)
            {
                owner.Faults.OnFlushed();
                return;
            }

            var staged = preparedWal == Guid.Empty ? default : (snapshot.WalPosition.Offset, snapshot.LastIncludedIndex);
            owner.LogLength = await FollowerLogDurable.ReplaceLogAsync(
                journal,
                owner,
                (retained.Offset, owner.LogLength, retained.FirstIndex, owner.LastLogIndex),
                snapshot.WalPosition.RewrittenGeneration,
                cancellationToken,
                staged).ConfigureAwait(false);
            journal.ShiftOffsets(removedBytes);
        }
        catch
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw;
        }
    }

    private static async Task<bool> StageCompactionWalAsync(
        FollowerLogJournal journal,
        IFollowerLogContext owner,
        AsyncLock gate,
        GroupSnapshotCompaction capture,
        Guid snapshot,
        CancellationToken cancellationToken)
    {
        Task copy;
        using (await gate.LockAsync(cancellationToken).ConfigureAwait(false))
        {
            if (owner.Refuses || owner.Meta.CurrentTerm != capture.CurrentTerm || journal.LogGeneration != capture.Snapshot.WalPosition.Generation ||
                journal.SnapshotBaseline.LastIncludedIndex != capture.PreviousIndex || journal.PreparedWal.Copy is { IsCompleted: false })
                return false;

            copy = FollowerLogDurable.StageWalAsync(journal, owner.Durability, in capture, cancellationToken);
            journal.PreparedWal = (snapshot, copy);
        }

        await copy.ConfigureAwait(false);
        return true;
    }
}
