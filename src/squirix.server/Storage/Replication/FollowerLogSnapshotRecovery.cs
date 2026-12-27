using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Storage.Replication;

/// <summary>Startup recovery of the published snapshot: checks it against the durable metadata and restores its baseline.</summary>
internal static class FollowerLogSnapshotRecovery
{
    /// <summary>Restores the idempotency baseline from a compatible published snapshot and returns its included index.</summary>
    /// <param name="journal">The paired in-memory journal state.</param>
    /// <param name="owner">The log being recovered.</param>
    /// <param name="cancellationToken">A token to observe while reading.</param>
    /// <returns>The snapshot's included index, or <c language="csharp">0</c> when no snapshot is published.</returns>
    /// <exception cref="InvalidDataException">
    /// The published snapshot is corrupt, belongs to another group, or conflicts
    /// with the durable topology metadata.
    /// </exception>
    internal static async Task<ulong> RestoreSnapshotBaseAsync(FollowerLogJournal journal, IFollowerLogContext owner, CancellationToken cancellationToken)
    {
        journal.SnapshotWalPosition = default;
        if (!journal.Snapshot.SnapshotExists)
            return 0UL;

        try
        {
            var snapshot = await journal.Snapshot.ReadPublishedAsync(cancellationToken).ConfigureAwait(false);
            if (snapshot == null)
                return 0UL;

            var value = snapshot.Value;
            if (value.RangeImage.IsEmpty == (journal.RangeCluster != null))
                throw new InvalidDataException("The replica checkpoint belongs to a different storage format.");

            var range = value.RangeImage.IsEmpty ? null : RangeGroupImage.Unpack(value.RangeImage.Span);
            if (range != null && (range.Cluster != journal.RangeCluster || !string.Equals(range.Group.ToString("N"), owner.GroupId, StringComparison.Ordinal) ||
                                  range.Configuration != value.VotingConfiguration?.Index || range.Applied.Index != value.LastIncludedIndex ||
                                  range.Applied.Term != value.LastIncludedTerm))
                throw new InvalidDataException("The replica checkpoint cannot authorize this range boundary.");

            ValidateSnapshot(owner, in value);

            // Reconcile and durably persist the snapshot metadata BEFORE mutating in-memory recovery state. If the
            // persisting is canceled (OperationCanceledException, preserved as retryable by PersistMetaOrFailReadinessAsync)
            // or fails, the instance is left without partially restored idempotency/baseline, so a retry of OpenAsync on
            // the same instance cannot operate on inconsistent state. See F37.
            await ReconcileSnapshotMetadataAsync(journal, owner, snapshot.Value, cancellationToken).ConfigureAwait(false);
            owner.Idempotency.RestoreFromSnapshot(range?.Receipts ?? value.CommittedOutcomes, value.CapturedUtc, []);
            if (range == null)
                owner.Idempotency.RetryHistory.Merge(value.RetryCheckpoint.Span);

            owner.RestoreBaseline(SnapshotBaseline.From(snapshot.Value));
            journal.SnapshotWalPosition = snapshot.Value.WalPosition;
            return snapshot.Value.LastIncludedIndex;
        }
        catch (InvalidDataException)
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw;
        }
    }

    /// <summary>
    /// Reconciles the published snapshot's term, vote, topology fingerprint, configuration generation, and
    /// watermarks with the durable metadata, persisting the repaired metadata before readiness so a replica
    /// restarted after a crash between snapshot publication and metadata advance does not load stale state.
    /// </summary>
    /// <param name="journal">The paired in-memory journal state.</param>
    /// <param name="owner">The log being recovered.</param>
    /// <param name="snapshot">The published snapshot loaded from the disk.</param>
    /// <param name="cancellationToken">A token to observe while persisting metadata.</param>
    private static async Task ReconcileSnapshotMetadataAsync(FollowerLogJournal journal, IFollowerLogContext owner, GroupSnapshot snapshot, CancellationToken cancellationToken)
    {
        var included = snapshot.LastIncludedIndex;
        var commit = Math.Max(owner.Meta.CommitIndex, Math.Min(snapshot.CommitIndex, included));
        var candidate = owner.Meta;
        var changed = false;

        if (commit > candidate.CommitIndex)
        {
            candidate = candidate with { CommitIndex = commit };
            changed = true;
        }

        // A snapshot is authoritative for the covered prefix: a higher included term advances the durable
        // term and clears any vote cast in the older term before readiness, mirroring InstallAsync.
        var termRaised = snapshot.LastIncludedTerm > candidate.CurrentTerm;
        if (termRaised)
        {
            candidate = candidate with { CurrentTerm = snapshot.LastIncludedTerm, VotedFor = string.Empty };
            changed = true;
        }

        if (candidate.TopologyFingerprint.IsEmpty && !snapshot.TopologyFingerprint.IsEmpty)
        {
            candidate = candidate with { TopologyFingerprint = snapshot.TopologyFingerprint };
            changed = true;
        }

        if (snapshot.ConfigurationGeneration > candidate.ConfigurationGeneration)
        {
            candidate = candidate with { ConfigurationGeneration = snapshot.ConfigurationGeneration };
            changed = true;
        }

        if (!changed)
            return;

        // A raised term is mirrored into both slots, like every term step; other repairs go to one slot.
        var persist = termRaised
            ? FollowerLogAppend.PersistMirroredMetaOrFailReadinessAsync(journal, owner, candidate, cancellationToken)
            : FollowerLogAppend.PersistMetaOrFailReadinessAsync(journal, owner, candidate, cancellationToken);
        await persist.ConfigureAwait(false);
        owner.Meta = candidate;
    }

    private static void ValidateSnapshot(IFollowerLogContext owner, in GroupSnapshot snapshot)
    {
        if (!string.Equals(snapshot.GroupId, owner.GroupId, StringComparison.Ordinal))
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw new InvalidDataException($"Replica group '{owner.GroupId}' snapshot belongs to group '{snapshot.GroupId}'.");
        }

        if (FollowerLogSnapshot.SnapshotTopologyMismatch(owner, in snapshot) != null)
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw new InvalidDataException($"Replica group '{owner.GroupId}' snapshot topology or configuration generation conflicts with durable metadata.");
        }

        // A snapshot whose commit index falls below its included index is malformed: the committed prefix it
        // claims to cover is internally inconsistent, and adopting its boundary would let LastAppliedIndex
        // exceed CommitIndex. ReconcileSnapshotMetadataAsync assumes the decoder already rejected this; guard
        // here so recovery fails readiness before persisting an incoherent watermark, matching
        // ValidateInstallEligibility on the installation path.
        if (snapshot.CommitIndex < snapshot.LastIncludedIndex)
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw new InvalidDataException(
                $"Replica group '{owner.GroupId}' snapshot commit index '{snapshot.CommitIndex}' is below its included index '{snapshot.LastIncludedIndex}'.");
        }

        // Terms start at 1. A zero-included term collides with the unverifiable-term sentinel used by
        // TermAtApplied and would make DivergentBoundary discard the entire durable suffix.
        if (snapshot is { LastIncludedIndex: > 0UL, LastIncludedTerm: 0UL })
        {
            owner.Readiness = FollowerLogReadiness.Failed;
            throw new InvalidDataException($"Replica group '{owner.GroupId}' snapshot included term is zero at index '{snapshot.LastIncludedIndex}'.");
        }
    }
}
