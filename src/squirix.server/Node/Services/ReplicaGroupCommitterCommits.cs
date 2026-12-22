using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>The commits under the commit gate, the commit attempt, and the coordinator construction of <see cref="ReplicaGroupCommitter" />.</summary>
internal static class ReplicaGroupCommitterCommits
{
    /// <summary>The most keys one expiry batch decides, so one batch fits the acknowledgement buffer of a follower slot and the backlog of a sender.</summary>
    internal const int MaxExpiriesPerCommit = 64;

    internal static RangeTransferReplay PreviewRangeProposal(RangeServingPrefix prefix, ReadOnlySpan<byte> encoded, HandoffLogPosition stamp)
    {
        var pending = prefix.ForkReplay();
        try
        {
            pending.Append(encoded, stamp);
            return pending;
        }
        catch (InvalidDataException)
        {
            // A new coordinator can advance the cursor between discovery and the commit gate.
            // Only a locally encoded proposal can be refused here. Committed replay remains strict.
            throw ServerOpContract.SlotTransferInProgress();
        }
    }

    extension(ReplicaGroupCommitter committer)
    {
        /// <summary>Closes the senders of a pipeline and logs a failure instead of throwing it, so the teardown that follows always runs.</summary>
        /// <param name="pipeline">The pipeline to close.</param>
        /// <returns>An asynchronous operation.</returns>
        internal async ValueTask CloseSendersAsync(ReplicaGroupCommitPipeline pipeline)
        {
            if (await pipeline.CloseAsync().ConfigureAwait(false) is { } failure)
                ReplicaFollowerLog.ReplicaFollowerSenderCloseFailed(committer.Log, failure);
        }

        /// <summary>Commits one write: queues it for a commit batch of the group, prepares it at its log index under the commit gate, commits it, and decodes its outcome.</summary>
        /// <typeparam name="TResult">The decoded outcome.</typeparam>
        /// <param name="request">The write request and its preparation and replay behavior.</param>
        /// <param name="decode">Decodes the committed outcome.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation fields.</param>
        /// <param name="direct">Native routing proof retained while the request waits for the commit gate.</param>
        /// <returns>The decoded outcome of the committed write.</returns>
        /// <exception cref="ServerOpIdMismatchException">The operation identifier is reused with another request.</exception>
        /// <exception cref="SquirixException">The outcome of the operation is unknown, or the write is refused retryably.</exception>
        /// <exception cref="ServerCallException">
        /// The write was refused before anything of it was scheduled: no leader (shutdown, or a retired leadership), no verified majority, or a stale term; nothing was written.
        /// </exception>
        /// <remarks>
        /// The typed writes built on this method are in <see cref="ReplicaGroupCommitterWrites" />, the batching in <see cref="ReplicaGroupCommitterBatches" />.
        /// The prepare runs on the commit budget, not on <paramref name="cancellationToken" />: a write a leader took into a batch is decided whatever its caller does.
        /// </remarks>
        internal async Task<TResult> CommitAsync<TResult>(
            ReplicaCommitRequestBase request,
            Func<ReadOnlyMemory<byte>, TResult> decode,
            CancellationToken cancellationToken,
            object? scope = null,
            ClusterDirectHint? direct = null)
        {
            request.LogScope = scope;
            request.DirectHint = direct;
            try
            {
                committer.ThrowIfDisposed();
                await committer.WaitForLocalRecoveryAsync(cancellationToken).ConfigureAwait(false);
                committer.ThrowIfDisposed();
            }
            catch (ObjectDisposedException)
            {
                // The committer is disposing: the write was never admitted, so nothing of it was read or written. A retained entry of this operation
                // still decides the answer first.
                return decode(committer.Refused(request));
            }

            return decode(await committer.SubmitAsync(request, cancellationToken).ConfigureAwait(false));
        }

        /// <summary>Commits a metadata command under the elected leader's normal admission and quorum gate.</summary>
        /// <param name="command">The command to stamp with the current term and log position.</param>
        /// <param name="cancellationToken">Cancellation token for admission before the commit is prepared.</param>
        /// <returns>The durable catalog at the applied command's revision.</returns>
        /// <exception cref="InvalidOperationException">The group has no catalog applier or failed to publish the committed revision.</exception>
        internal Task<CatalogCheckpoint> CommitCatalogAsync(CatalogLogCommand command, CancellationToken cancellationToken) =>
            committer.CommitCatalogAsync(command, null, cancellationToken);

        internal async Task<CatalogCheckpoint> CommitCatalogAsync(CatalogLogCommand command,
            RangePlacementFence? admission, CancellationToken cancellationToken)
        {
            if (committer.Applier.Catalog is not { } catalog || committer.Election == null)
                throw new InvalidOperationException("A catalog command requires an elected metadata group committer.");

            await committer.WaitForLocalRecoveryAsync(cancellationToken).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(cancellationToken).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, cancellationToken).ConfigureAwait(false);
            if (admission is { } fence && !fence.Current(committer.Tenure, catalog.Current))
                throw new OperationCanceledException("Placement observation expired while waiting for the catalog.");

            var stamped = command with { Term = committer.Tenure!.Term, Index = committer.PeekNextIndex() };
            var prepared = factory.PrepareCatalog(stamped);
            using var binding = admission is { } current
                ? (committer.RunningPipeline ?? throw new RangePlacementExpiredException()).BindPlacement(prepared, current)
                : null;
            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, prepared).ConfigureAwait(false);

            // A transfer participant may need this decision before the next periodic Raft heartbeat.
            if (command.Operation == CatalogOperation.Transfer)
                committer.RunningPipeline?.Heartbeat(true);

            return catalog.Current is { } published && published.Revision >= stamped.Index
                ? published
                : throw new InvalidOperationException("Committed catalog command did not reach the published revision.");
        }

        internal Task<HandoffLogPosition?> CommitSourceHandoffAsync(ReplicaSourceHandoffRecord command, CancellationToken cancellationToken)
        {
            var bytes = HandoffCommitBounds.Charge(command.Intent.Lower, command.Intent.Upper);
            return bytes <= HandoffCommitBounds.MaximumBytes
                ? committer.CommitSourceRunItemAsync(command, bytes, cancellationToken)
                : committer.CommitLargeSourceHandoffAsync(command, cancellationToken);
        }

        internal Task<ReplicaTargetStageState?> CommitTargetStageAsync(ReplicaTargetStageRecord command, CancellationToken cancellationToken) =>
            committer.CommitHandoffStageOrSealAsync(command with { SourceImage = false }, cancellationToken);

        internal Task<ReplicaTargetStageState?> CommitSourceImageAsync(ReplicaTargetStageRecord command, CancellationToken cancellationToken) =>
            committer.CommitHandoffStageOrSealAsync(command with { SourceImage = true }, cancellationToken);

        /// <summary>Runs the expiry of several keys under one hold of the commit gate: decides each on the leader clock and commits the tombstones of the expired entries as one run.</summary>
        /// <param name="keys">Target caches and keys, at most <see cref="MaxExpiriesPerCommit" />; a repeated key is decided once.</param>
        /// <returns>
        /// One result per input key, in order. A live key is <see cref="ReplicaExpiryStatus.Live" /> with its stored entry, an absent key is
        /// <see cref="ReplicaExpiryStatus.Absent" />, and an expired key is <see cref="ReplicaExpiryStatus.Tombstoned" /> once its tombstone is
        /// committed. When the run of tombstones fails, each key it carried, or whose tombstone is in an unresolved state, is
        /// <see cref="ReplicaExpiryStatus.Failed" /> with the client failure; the other keys keep their decided result.
        /// </returns>
        /// <exception cref="ArgumentOutOfRangeException"><paramref name="keys" /> holds more than <see cref="MaxExpiriesPerCommit" /> keys.</exception>
        /// <exception cref="ServerCallException">The batch was refused before any key was decided: no leader or a stale term.</exception>
        /// <remarks>
        /// Each key is read again under the gate, so a key rewritten or touched after the scan of the caller is returned live and gets no tombstone,
        /// and the tombstones take consecutive log indexes. They are committed with one append and one majority; a failure of that run is the same
        /// for every tombstone of it. A tombstone whose identity the group already retains is not appended again: a committed one is reported as
        /// <see cref="ReplicaExpiryStatus.Tombstoned" />, an unresolved one as <see cref="ReplicaExpiryStatus.Failed" /> with an unknown outcome, so
        /// a run of one tombstone and a longer run map the same. A batch that finds nothing to tombstone appends nothing. A key whose
        /// decision fails for a reason other than the budget is <see cref="ReplicaExpiryStatus.Failed" /> alone. It takes no caller token, since one
        /// batch serves every caller of its keys: the commit budget bounds the wait before the append.
        /// The request of the whole run is built on the committer thread under the gate; the cost of that is measured with the SetAsync latency.
        /// </remarks>
        internal async Task<ReplicaExpiryResult[]> CommitExpiriesAsync(IReadOnlyList<(string CacheName, string Key)> keys)
        {
            ArgumentNullException.ThrowIfNull(keys);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(keys.Count, MaxExpiriesPerCommit);
            committer.ThrowIfDisposed();
            var batch = new ExpiryRun(keys.Count);
            if (keys.Count == 0)
                return batch.Results;

            using var budget = new CancellationTokenSource(committer.CommitBudget, committer.BudgetTimeProvider);
            await committer.WaitForLocalRecoveryAsync(budget.Token).ConfigureAwait(false);
            committer.ThrowIfDisposed();
            using var catchUp = await committer.CatchUpGate.LockAsync(budget.Token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(budget.Token).ConfigureAwait(false);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, budget.Token).ConfigureAwait(false);
            await committer.DecideExpiriesAsync(factory, keys, batch, budget.Token).ConfigureAwait(false);
            if (batch.Run.Count > 0)
            {
                try
                {
                    var run = batch.Run;
                    _ = await committer.CommitWithPreAppendResyncAsync(coordinator, run[0], run.Count > 1 ? [.. run] : null).ConfigureAwait(false);
                }
                catch (Exception error) when (error is SquirixException or ServerCallException or ServerOpIdMismatchException)
                {
                    batch.FailRun(error);
                }
            }

            batch.CopyRepeats();
            return batch.Results;
        }

        /// <summary>Runs the expiry of a chunk of keys for the expiry queue: the entry or the failure of each key.</summary>
        /// <param name="keys">Target caches and keys, at most <see cref="MaxExpiriesPerCommit" />.</param>
        /// <returns>One pair per key, in order: the live entry, or the failure of that key's tombstone; both <see langword="null" /> once the tombstone is committed or when the key is absent.</returns>
        /// <exception cref="SquirixException">The chunk was refused as a whole.</exception>
        internal async Task<(NodeCacheEntry<StoredValue>? Entry, Exception? Failure)[]> CommitExpiryChunkAsync(IReadOnlyList<(string CacheName, string Key)> keys)
        {
            var results = await committer.CommitExpiriesAsync(keys).ConfigureAwait(false);
            var mapped = new (NodeCacheEntry<StoredValue>? Entry, Exception? Failure)[results.Length];
            for (var i = 0; i < results.Length; i++)
                mapped[i] = (results[i].Entry, results[i].Failure);

            return mapped;
        }

        /// <summary>Commits a prepared mutation, or a dense run that starts with it, on the coordinator and maps every failure to the stable client contract.</summary>
        /// <param name="coordinator">The running coordinator.</param>
        /// <param name="mutation">The prepared mutation; the first entry of <paramref name="run" /> when there is one.</param>
        /// <param name="run">The prepared mutations of a run of several entries, consecutive from the next log index; <see langword="null" /> for a single write.</param>
        /// <param name="scope">Explicit request log correlation fields.</param>
        /// <returns>The committed outcome payload; of the last entry of a run.</returns>
        /// <exception cref="SquirixException">The outcome is unknown, or the write is refused retryably.</exception>
        /// <exception cref="ServerOpIdMismatchException">The operation identifier is reused with another request.</exception>
        /// <exception cref="ServerCallException">The log refused the local append with a stale term: stale-term, nothing was written.</exception>
        /// <remarks>
        /// Runs under the commit gate. A top-level <see cref="ReplicaShutdownRefusedException" /> that finds no entry of the write in the log was raised before
        /// any entry of it was scheduled, so it is answered as no leader; an inner exception or a plain disposal is never mapped. A failure of a run
        /// is reported for every entry of it. The log is asked whether it holds the first entry only: a run is appended as one request, so a durable
        /// prefix always holds it.
        /// </remarks>
        internal async ValueTask<ReadOnlyMemory<byte>> CommitWithPreAppendResyncAsync(ReplicaCommitCoordinator coordinator, PreparedReplicaMutation mutation, PreparedReplicaMutation[]? run = null, object? scope = null)
        {
            var failedBefore = committer.LocalAppends.Snapshot().Failed;
            try
            {
                if (run == null)
                    return await coordinator.CommitAsync(mutation, committer.CommitBudget, CancellationToken.None).ConfigureAwait(false);

                await coordinator.CommitBatchAsync(run, committer.CommitBudget, CancellationToken.None).ConfigureAwait(false);
                return run[^1].OutcomePayload;
            }
            catch (RangePlacementExpiredException)
            {
                // The coordinator released the exact reservation without touching either log.
                throw;
            }
            catch (Exception error) when (IsPostAppendOutcome(error))
            {
                // A durable majority may hold the entry: keep the reservation and sequencing untouched and report the stable contract
                // (gRPC Unavailable with COMMIT_OUTCOME_UNKNOWN), so callers stop instead of retrying under a new identity.
                committer.ReportPostAppendFailure(error, failedBefore, scope);
                committer.Metrics?.ReportUnknownCommit(GroupRecordKinds.Of(mutation));
                throw ServerOpContract.CommitOutcomeUnknown();
            }
            catch (Exception error)
            {
                if (await committer.MapPreAppendFailureAsync(error, mutation, failedBefore, true, scope).ConfigureAwait(false) is { } mapped)
                    throw mapped;

                throw;
            }
        }

        /// <summary>Creates the commit coordinator of a start over its pipeline and the recovered leader tail.</summary>
        /// <param name="slots">The number of replicas of the group, this node included, and the slot of this node, the leader.</param>
        /// <param name="pipeline">The pipeline of the new coordinator.</param>
        /// <param name="log">The owned group log.</param>
        /// <param name="status">Durable log status of the leader.</param>
        /// <param name="eligibility">Replica eligibility of the group.</param>
        /// <param name="recoveredTail">The recovered uncommitted tail entries.</param>
        /// <returns>The coordinator.</returns>
        internal ReplicaCommitCoordinator CreateCoordinator(
            (int ReplicaCount, int LeaderReplicaIndex) slots,
            IReplicaCommitPipeline pipeline,
            IFollowerLog log,
            in FollowerLogStatus status,
            ReplicaEligibility eligibility,
            ReplicaRecoveredTail? recoveredTail)
        {
            var logger = committer.Log;
            return new ReplicaCommitCoordinator(
                new ReplicaCommitCoordinatorOptions(slots.ReplicaCount, status.LastLogIndex, status.CommitIndex, ReplicaGroupCommitter.MaxInFlight, slots.LeaderReplicaIndex)
                {
                    Voting = status.VotingConfiguration?.Voting,
                },
                pipeline,
                ReplicaGroupCommitter.NoOpCommitHooks.Instance,
                log.Idempotency,
                eligibility,
                recoveredTail)
            {
                // The coordinator's teardown is part of this committer's dispose, so it never waits longer than this committer's budget.
                ShutdownBudget = committer.ShutdownBudget < ReplicaCommitCoordinator.DefaultShutdownBudget ? committer.ShutdownBudget : ReplicaCommitCoordinator.DefaultShutdownBudget,
                BudgetTimeProvider = committer.BudgetTimeProvider,
                ObserveTimeProvider = TimeProvider.System,
                VotingRecord = status.VotingConfiguration,
                ShutdownLeakReporter = budget => ReplicaCommitLog.ReplicaCoordinatorLeakedOnShutdown(logger, budget),
                AbandonedWorkFaultReporter = error => ReplicaCommitLog.ReplicaCoordinatorAbandonedWorkFaulted(logger, error),
            };
        }

        /// <summary>Reports an unknown commit outcome and invalidates the started state if the local append was unconfirmed.</summary>
        /// <param name="error">The failure after the append began.</param>
        /// <param name="failedBefore">The number of failed local appends before the commit.</param>
        /// <param name="scope">Explicit request log correlation fields.</param>
        internal void ReportPostAppendFailure(Exception error, ulong failedBefore, object? scope = null)
        {
            if (error.InnerException is GroupLogAppendUnconfirmedException unconfirmed)
            {
                // The own append failed with its frames possibly on disk: the interrupted append may leave the durable log ahead of the
                // pipeline positions, so rebuild them on the next start, and report the fault of the log like any refused local append.
                committer.DropStartedState();
                committer.ReportLocalAppendFault(unconfirmed, failedBefore);
            }

            ReplicaCommitLog.ReplicaCommitOutcomeUnknown(committer.Log, error, scope);
        }

        /// <summary>Maps a failure of the local appending of a run to the stable client contract; it returns <see langword="null" /> for a failure that has no mapping.</summary>
        /// <param name="error">The failure of the commit.</param>
        /// <param name="mutation">The first entry of the run.</param>
        /// <param name="failedBefore">The number of failed local appends before the commit.</param>
        /// <param name="reportUnknown">Whether an unknown outcome is counted here; a run counts it once per write of it, where each write is decided.</param>
        /// <param name="scope">Explicit request log correlation fields.</param>
        /// <returns>The client failure, or <see langword="null" /> when <paramref name="error" /> is to be rethrown as it is.</returns>
        /// <remarks>The log may hold the entry, so its outcome is unknown, or the budget ended before the append; the leadership is stale, or there is no leader.</remarks>
        internal async ValueTask<Exception?> MapPreAppendFailureAsync(Exception error, PreparedReplicaMutation mutation, ulong failedBefore, bool reportUnknown = true, object? scope = null)
        {
            // Refused when the identities were reserved, before anything was appended: the pipeline positions stand, so the started
            // state is kept.
            if (error is InvalidOperationException invalid && DefiniteRefusal(invalid) is { } refusal)
            {
                // One report per refused call, whether it carried one entry or a run.
                if (invalid.Message.StartsWith(ReplicaCommitCoordinator.IdempotencyCapacityCode, StringComparison.Ordinal))
                    committer.Metrics?.ReportIdempotencyRefusal(committer.Probe.SelfId, committer.GroupId);

                return refusal;
            }

            // The local appending was refused before anything was marked appended: an interrupted
            // append may leave the durable log ahead of the pipeline positions, so drop the started
            // state and rebuild from status.LastLogIndex on the next attempt.
            committer.DropStartedState();
            committer.ReportLocalAppendFault(error, failedBefore);

            // The log may still hold the entry (its frames were durable when the write behind them failed): the next start recovers and
            // pins it as the tail, and a majority may commit it, so the caller must not be told the write was refused.
            if (!await committer.HoldsEntryAsync(mutation).ConfigureAwait(false))
            {
                return error switch
                {
                    // The commit runs on the budget only, so a cancellation here is the budget expiring before the append: a definite refusal.
                    OperationCanceledException => ServerOpContract.TooManyRequests(ReplicaGroupCommitter.CommitBudgetRefusalReason),

                    // The log refused the entry because a higher term reached it durably: nothing was appended, and this leadership is stale.
                    ReplicaTermSupersededException => StaleTermFailure.Create(null, 0),
                    ReplicaShutdownRefusedException => ServerOpContract.NoLeaderAuthority(),
                    _ => null,
                };
            }

            ReplicaCommitLog.ReplicaCommitOutcomeUnknown(committer.Log, error, scope);
            if (reportUnknown)
                committer.Metrics?.ReportUnknownCommit(GroupRecordKinds.Of(mutation));

            return ServerOpContract.CommitOutcomeUnknown();
        }

        private async Task<HandoffLogPosition?> CommitLargeSourceHandoffAsync(ReplicaSourceHandoffRecord command, CancellationToken cancellationToken)
        {
            if (committer.Applier.SourceAuthority is not { } source || committer.Election == null)
                throw new InvalidOperationException("A source fence requires an elected dynamic data group.");

            await committer.WaitForLocalRecoveryAsync(cancellationToken).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(cancellationToken).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            if (!AuthorizesHandoffSource(committer, command))
                return null;

            var (coordinator, factory) = await committer.EnsureStartedAsync(true, cancellationToken).ConfigureAwait(false);
            if (command.Action == ReplicaSourceHandoffAction.Freeze &&
                source.Read(command.Intent.Slot)?.Frozen is { } existing && existing.Intent == command.Intent)
                return existing.Position;

            var stamp = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var entry = new FollowerLogEntry(stamp.Index, stamp.Term, ReplicaSourceHandoffCodec.Encode(command with { Position = stamp }));
            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            return source.Read(command.Intent.Slot)?.LastPosition == stamp ? stamp : null;
        }

        internal async Task<RangeGeometryRecord> CommitGeometryAsync(RangeGeometryRecord command, ulong expectedTerm, CancellationToken token)
        {
            if (committer.Registry.EntryPolicy.RangeCluster is not { } cluster ||
                committer.Applier.RangeParticipant is not RangeParticipant participant || committer.Election == null ||
                command.Cluster != cluster || command.Group != committer.Applier.ReplicaGroup)
                throw ServerOpContract.SlotTransferInProgress();

            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var stamp = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var configuration = command.Change.SourceConfiguration;
            if (expectedTerm != stamp.Term ||
                committer.RunningPipeline?.VotingConfiguration is not { IsJoint: false } voting || voting.Index != configuration ||
                committer.Applier.RangePrefix is not { } prefix || stamp.Index != committer.Applier.AppliedIndex + 1 ||
                !prefix.Matches(cluster, command.Group, configuration, new HandoffLogPosition(stamp.Index - 1, stamp.Term)))
                throw ServerOpContract.SlotTransferInProgress();

            var stamped = command with
            {
                Position = stamp,
                Barrier = command.Step == RangeGeometryStep.Fence ? stamp : command.Barrier,
            };
            if (!participant.AuthorizesGeometry(stamped))
                throw ServerOpContract.SlotTransferInProgress();

            var entry = new FollowerLogEntry(stamp.Index, stamp.Term, stamped.Encode());
            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            if (committer.Applier.RangePrefix is not { } applied || !applied.Matches(cluster, command.Group, configuration, stamp) ||
                applied.ForkReplay().Geometry(command.Change.Attempt) is not { } actual || !entry.PayloadSpan.SequenceEqual(actual.Encode()))
                throw ServerOpContract.CommitOutcomeUnknown();

            committer.RunningPipeline?.Heartbeat(true);
            return stamped;
        }

        internal async Task<RangeTransferRecord> CommitRangeTransferAsync(RangeTransferRecord command, CancellationToken token, ulong? expectedTerm = null)
        {
            if (committer.Registry.EntryPolicy.RangeCluster is not { } cluster ||
                committer.Applier.RangeParticipant is not { } participant || committer.Election == null ||
                command.Identity.Cluster != cluster || command.Group != committer.Applier.ReplicaGroup)
                throw ServerOpContract.SlotTransferInProgress();

            if (command is { Step: RangeTransferStep.Seal or RangeTransferStep.Activate, Sequence: 0 })
                return await committer.CommitControlAsync(command, expectedTerm, token).ConfigureAwait(false);

            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            // A full target may have no client traffic to trigger collection between batches.
            // Keep the new stamp and every authority check after the optional replicated collection.
            if (participant is RangeParticipant local && (command.Step == RangeTransferStep.Freeze ||
                command is { Step: RangeTransferStep.Chunk, Sequence: 0 }) &&
                (!expectedTerm.HasValue || expectedTerm == committer.Tenure!.Term) && participant.Authorizes(command))
                await local.CollectRetriesAsync(committer, coordinator, factory, command.Identity).ConfigureAwait(false);

            var stamp = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var configuration = command.Group == command.Identity.Target ? command.Identity.TargetConfiguration : command.Identity.SourceConfiguration;
            if ((expectedTerm.HasValue && expectedTerm != stamp.Term) ||
                committer.RunningPipeline?.VotingConfiguration is not { IsJoint: false } voting || voting.Index != configuration ||
                committer.Applier.RangePrefix is not { } prefix || stamp.Index != committer.Applier.AppliedIndex + 1 ||
                !prefix.Matches(cluster, command.Group, configuration, new HandoffLogPosition(stamp.Index - 1, stamp.Term)))
                throw ServerOpContract.SlotTransferInProgress();

            // Two catalog leaders can deliver the same decision across an election.
            // Reuse only the exact applied receipt while the reservation is still live.
            if (command.Step == RangeTransferStep.Activate && command.Position == default &&
                prefix.ForkReplay().Latest(command.Identity.Attempt) is { Step: RangeTransferStep.Activate } prior)
            {
                if (!command.Chunk.IsEmpty || !prior.Chunk.IsEmpty ||
                    (command with { Position = prior.Position, Chunk = prior.Chunk }) != prior ||
                    !participant.Authorizes(prior) ||
                    committer.Election.ReadRoute() is not { HasAuthority: true } route || route.Term != stamp.Term)
                    throw ServerOpContract.SlotTransferInProgress();

                return prior;
            }

            var stamped = command with
            {
                Position = stamp,
                Freeze = command.Step == RangeTransferStep.Freeze ? stamp : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? stamp : command.Seal,
            };
            var entry = new FollowerLogEntry(stamp.Index, stamp.Term, stamped.Encode());
            var pending = PreviewRangeProposal(prefix, entry.PayloadSpan, stamp);
            if (!participant.Authorizes(stamped))
                throw ServerOpContract.SlotTransferInProgress();
            if (stamped is { Step: RangeTransferStep.Chunk, Sequence: 0 } && !prefix.TryReserve(stamped.Chunk.Span, out _))
                throw new RangeExportLimitException();

            if (stamped is { Step: RangeTransferStep.Seal, Sequence: > 0 })
            {
                if (!committer.Registry.TryGetLog(committer.GroupId, out var log) ||
                    !await RangeParticipantStage.VerifyReceiptsAsync(prefix.ForkReplay(), stamped,
                        (index, ct) => log.ReadEntriesAsync(index, 1, ct, HandoffFields.ImageChunkBytes + 32768), token).ConfigureAwait(false) ||
                    !ReferenceEquals(prefix, committer.Applier.RangePrefix) ||
                    committer.Election.ReadRoute() is not { HasAuthority: true } view || view.Term != stamp.Term ||
                    !participant.Authorizes(stamped))
                    throw ServerOpContract.SlotTransferInProgress();
            }

            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            if (committer.Applier.RangePrefix is not { } applied || !applied.Matches(cluster, command.Group, configuration, stamp) ||
                applied.ForkReplay().Latest(command.Identity.Attempt) != pending.Latest(command.Identity.Attempt))
                throw ServerOpContract.CommitOutcomeUnknown();

            committer.RunningPipeline?.Heartbeat(true);
            return stamped;
        }

        private Task<ReplicaTargetStageState?> CommitHandoffStageOrSealAsync(ReplicaTargetStageRecord command, CancellationToken token)
        {
            if (command.IsPrecopy)
                return committer.CommitPrecopyStageAsync(command, token);

            var grouped = (command.Action is ReplicaTargetStageAction.Seal or ReplicaTargetStageAction.Activate) &&
                HandoffCommitBounds.Charge(command.Intent.Lower, command.Intent.Upper) <= HandoffCommitBounds.MaximumBytes;
            return grouped ? committer.CommitStageRunItemAsync(command, token) : committer.CommitHandoffStageAsync(command, token);
        }

        private async Task<ReplicaTargetStageState?> CommitHandoffStageAsync(ReplicaTargetStageRecord command, CancellationToken cancellationToken)
        {
            if (committer.Applier.SourceAuthority is not { } authority || committer.Election == null ||
                !committer.Registry.TryGetLog(committer.GroupId, out var log))
                throw new InvalidOperationException("Handoff staging requires an elected dynamic data group.");

            await committer.WaitForLocalRecoveryAsync(cancellationToken).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(cancellationToken).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(cancellationToken).ConfigureAwait(false);
            if (!AuthorizesHandoffStage(committer, command, authority))
                return null;

            var (coordinator, factory) = await committer.EnsureStartedAsync(true, cancellationToken).ConfigureAwait(false);
            var current = await ReadStageAsync(log, command.Intent.Slot, cancellationToken).ConfigureAwait(false);
            if (command.Action == ReplicaTargetStageAction.Chunk && !CanStageNextChunk(current, command))
                return await ReplayChunkAsync(log, current, command, cancellationToken).ConfigureAwait(false);

            if (command.Action == ReplicaTargetStageAction.Seal && !await ValidateStageAsync(log, current, command, cancellationToken).ConfigureAwait(false))
                return null;

            if (command.FinishesImage && current?.AcceptsActivation(command) != true)
            {
                var activated = AlreadyActivated(current, command);
                if (activated != null && command.Action == ReplicaTargetStageAction.Activate)
                    await FlushActivationAsync(committer, log, activated.LastPosition.Index, cancellationToken).ConfigureAwait(false);

                return activated;
            }

            var stamp = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var entry = new FollowerLogEntry(stamp.Index, stamp.Term, ReplicaTargetStageCodec.Encode(command with { Position = stamp }));
            _ = await committer.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            var staged = await log.ReadTargetStageAsync(command.Intent.Slot, stamp.Index, cancellationToken).ConfigureAwait(false);
            if (staged?.LastPosition != stamp)
                return null;

            if (command.Action == ReplicaTargetStageAction.Activate)
                await FlushActivationAsync(committer, log, stamp.Index, cancellationToken).ConfigureAwait(false);

            return staged;
        }

        /// <summary>Decides each distinct key of a batch under the gate and collects the tombstones of the expired entries that are new to the group.</summary>
        /// <param name="factory">The running mutation factory.</param>
        /// <param name="keys">The keys of the batch.</param>
        /// <param name="batch">Receives the result of each key and the tombstones of the run.</param>
        /// <param name="cancellationToken">The budget token.</param>
        /// <returns>An asynchronous operation.</returns>
        /// <remarks>
        /// The tombstones take consecutive indexes from the next log index, so a tombstone the group already retains is left out before the
        /// next key is prepared: a committed one is answered as tombstoned, an unresolved one fails alone with an unknown outcome. A key whose
        /// decision throws fails alone, unless the budget ended.
        /// </remarks>
        private async Task DecideExpiriesAsync(ReplicaMutationFactory factory, IReadOnlyList<(string CacheName, string Key)> keys, ExpiryRun batch, CancellationToken cancellationToken)
        {
            var firstOf = new Dictionary<(string CacheName, string Key), int>(keys.Count);
            var firstIndex = committer.PeekNextIndex();
            for (var i = 0; i < keys.Count; i++)
            {
                if (!firstOf.TryAdd(keys[i], i))
                {
                    batch.Repeats[i] = firstOf[keys[i]];
                    continue;
                }

                PreparedReplicaMutation? tombstone;
                NodeCacheEntry<StoredValue>? current;
                try
                {
                    if (!committer.HasRangeAuthority(keys[i].CacheName, keys[i].Key))
                        throw ServerOpContract.SlotTransferInProgress();
                    committer.Applier.SourceAuthority?.RequireServing(keys[i].CacheName, keys[i].Key);
                    (tombstone, current) = await factory.PrepareExpireAsync(keys[i].CacheName, keys[i].Key, firstIndex + ulong.CreateChecked(batch.Run.Count), cancellationToken).ConfigureAwait(false);
                }
                catch (Exception error) when (!cancellationToken.IsCancellationRequested)
                {
                    // Nothing of this key reached the run, so it fails alone; the budget ending refuses the whole batch instead.
                    batch.Results[i] = ReplicaExpiryResult.Failed(error);
                    continue;
                }

                if (tombstone == null)
                {
                    batch.Results[i] = current == null ? ReplicaExpiryResult.Absent : ReplicaExpiryResult.Live(current);
                    continue;
                }

                var retained = committer.Registry.TryGetLog(committer.GroupId, out var log)
                    ? log.Idempotency.Lookup(tombstone.OperationScope, tombstone.OperationId, tombstone.OperationFingerprint.Span, out _)
                    : GroupIdempotencyLookup.Miss;
                if (retained == GroupIdempotencyLookup.Miss)
                {
                    batch.Add(i, tombstone);
                    continue;
                }

                batch.Results[i] = RetainedExpiry(retained);
            }
        }

        /// <summary>Tells whether the owned group log holds the entry of a prepared mutation.</summary>
        /// <param name="mutation">The prepared mutation.</param>
        /// <returns><see langword="true" /> when the log holds the entry.</returns>
        private ValueTask<bool> HoldsEntryAsync(PreparedReplicaMutation mutation) => committer.Registry.HoldsEntryAsync(committer.GroupId, mutation);
    }

    /// <summary>Tells whether a failure of the coordinator is an unknown outcome after the local append.</summary>
    /// <param name="error">The failure of the commit.</param>
    /// <returns><see langword="true" /> when the outcome is unknown.</returns>
    internal static bool IsPostAppendOutcome(Exception error) =>
        error is InvalidOperationException && error.Message.StartsWith(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);

    internal static bool AuthorizesHandoffStage(
        ReplicaGroupCommitter owner, ReplicaTargetStageRecord command, ReplicaSourceAuthority authority)
    {
        var participant = command.SourceImage ? command.Intent.Source : command.Intent.Target;
        var batch = FindAuthorizedBatch(owner, command.ClusterId, command.Intent, participant);
        return AuthorizesStage(batch, command) && (!command.SourceImage || HasSourceFence(authority.Read(command.Intent.Slot), command));
    }

    internal static bool AuthorizesHandoffSource(ReplicaGroupCommitter owner, ReplicaSourceHandoffRecord command) =>
        AuthorizesSource(FindAuthorizedBatch(owner, command.ClusterId, command.Intent, command.Intent.Source), command);

    internal static Task<bool> ValidateHandoffSealAsync(IFollowerLog log, ReplicaTargetStageState? previous, ReplicaTargetStageRecord seal, CancellationToken token) =>
        ValidateStageAsync(log, previous, seal, token);

    internal static Task<ReplicaTargetStageState?> ReplayHandoffChunkAsync(
        IFollowerLog log, ReplicaTargetStageState? state, ReplicaTargetStageRecord chunk, CancellationToken token) =>
        ReplayChunkAsync(log, state, chunk, token);

    internal static Task FlushHandoffActivationsAsync(ReplicaGroupCommitter owner, IFollowerLog log, ulong index, CancellationToken token) =>
        FlushActivationAsync(owner, log, index, token);

    private static CatalogTransferBatch? FindAuthorizedBatch(ReplicaGroupCommitter owner, Guid cluster, HandoffInterval intent, Guid participant)
    {
        var catalog = owner.ReadCatalog?.Invoke();
        if (catalog?.ClusterId != cluster || !Guid.TryParseExact(owner.GroupId, "N", out var group) || group != participant)
            return null;

        var claim = CatalogTransferLedger.Find(catalog.Transfers, intent.Slot);
        return claim?.Names(intent) == true ? claim.Batch : null;
    }

    private static bool AuthorizesSource(CatalogTransferBatch? batch, ReplicaSourceHandoffRecord command) =>
        command.Action switch
        {
            ReplicaSourceHandoffAction.Freeze => batch?.DecisionIndex == 0,
            ReplicaSourceHandoffAction.Abort => batch?.IsAborted == true && batch.DecisionIndex == command.DecisionIndex,
            ReplicaSourceHandoffAction.Retire => batch?.Decision is { } decision && batch.DecisionIndex == command.DecisionIndex &&
                                                 command.Freeze == decision.Freeze && command.Ready == decision.Ready &&
                                                 (batch.PublishedActivation == null || batch.PublishedActivation == command.Activation),
            _ => false,
        };

    private static bool AuthorizesStage(CatalogTransferBatch? batch, ReplicaTargetStageRecord command) =>
        command.Action switch
        {
            ReplicaTargetStageAction.Chunk or ReplicaTargetStageAction.Seal or ReplicaTargetStageAction.BeginPrecopy or
                ReplicaTargetStageAction.PrecopyChunk or ReplicaTargetStageAction.PrecopySeal => batch?.DecisionIndex == 0,
            ReplicaTargetStageAction.Abort => batch?.IsAborted == true && batch.DecisionIndex == command.AbortIndex,
            ReplicaTargetStageAction.Activate when !command.SourceImage => batch?.Decision is { } decision && batch.DecisionIndex == command.ActivationDecisionIndex &&
                                                  command.SourceFreeze == decision.Freeze && command.SealedAt == decision.Ready &&
                                                  string.Equals(command.Digest, decision.ManifestDigest, StringComparison.Ordinal),
            ReplicaTargetStageAction.ReleaseSource when command.SourceImage => batch?.Decision is { } chosen &&
                batch.DecisionIndex == command.ActivationDecisionIndex && command.SourceFreeze == chosen.Freeze,
            _ => false,
        };

    private static bool HasSourceFence(ReplicaSourceHandoffSlot? fence, ReplicaTargetStageRecord command) =>
        command.Action switch
        {
            ReplicaTargetStageAction.Chunk or ReplicaTargetStageAction.Seal =>
                fence?.Frozen is { } active && active.Intent == command.Intent && active.Position == command.SourceFreeze,
            ReplicaTargetStageAction.BeginPrecopy or ReplicaTargetStageAction.PrecopyChunk or ReplicaTargetStageAction.PrecopySeal =>
                fence?.Frozen == null && (fence == null || fence.Epoch < command.Intent.Epoch || fence.AttemptIndex < command.Intent.AttemptIndex),
            ReplicaTargetStageAction.Abort => true,
            ReplicaTargetStageAction.ReleaseSource => fence is { Frozen: null } && fence.Epoch == command.Intent.Epoch &&
                fence.AttemptIndex == command.Intent.AttemptIndex && fence.RetiredUpper == command.Intent.Upper &&
                fence.RetiredAll == (command.Intent.Upper == null),
            _ => false,
        };

    private static async Task<ReplicaTargetStageState?> ReadStageAsync(IFollowerLog log, int slot, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return await log.ReadTargetStageAsync(slot, status.CommitIndex, token).ConfigureAwait(false);
    }

    private static Task FlushActivationAsync(ReplicaGroupCommitter owner, IFollowerLog log, ulong index, CancellationToken token) =>
        owner.Applier.AppliedIndex >= index && owner.HandoffDurability is { } durability
            ? owner.Applier.FlushAsync(log, durability, token)
            : throw new InvalidOperationException("The target has not durably applied the activation.");

    private static ReplicaTargetStageState? AlreadyActivated(ReplicaTargetStageState? state, ReplicaTargetStageRecord command) =>
        state is { IsTerminal: true, IsAborted: false } && state.Intent == command.Intent && state.ActivationDecisionIndex == command.ActivationDecisionIndex
            ? state
            : null;

    private static bool CanStageNextChunk(ReplicaTargetStageState? state, ReplicaTargetStageRecord chunk) =>
        state switch
        {
            null => chunk.Sequence == 0,
            { IsTerminal: true } => chunk.Sequence == 0 && chunk.Intent.Epoch >= state.Intent.Epoch &&
                chunk.Intent.AttemptIndex > state.Intent.AttemptIndex,
            _ => state.Intent == chunk.Intent && state.SourceFreeze == chunk.SourceFreeze &&
                state.Ready == null && state.ChunkCount == chunk.Sequence,
        };

    private static async Task<ReplicaTargetStageState?> ReplayChunkAsync(
        IFollowerLog log, ReplicaTargetStageState? state, ReplicaTargetStageRecord chunk, CancellationToken token)
    {
        if (state?.IsTerminal != false || state.Intent != chunk.Intent || state.SourceFreeze != chunk.SourceFreeze ||
            chunk.Sequence < 0 || chunk.Sequence >= state.ChunkCount)
            return null;

        var retained = await ReplicaHandoffImageReader.ReadChunkAsync(log, state, chunk.Sequence, token).ConfigureAwait(false);
        return retained.Span.SequenceEqual(chunk.Payload.Span) ? state : null;
    }

    private static async Task<bool> ValidateStageAsync(IFollowerLog log, ReplicaTargetStageState? staged, ReplicaTargetStageRecord seal, CancellationToken token)
    {
        if (staged?.IsTerminal != false)
            return seal.Sequence == 0 && seal.Digest.AsSpan().SequenceEqual(ReplicaTargetStageDigest.Empty);

        if (staged.Intent != seal.Intent || staged.SourceFreeze != seal.SourceFreeze || staged.ChunkCount != seal.Sequence ||
            !string.Equals(staged.Digest, seal.Digest, StringComparison.Ordinal))
            return false;

        await new ReplicaHandoffImageReader(log, staged).ValidateAsync(token).ConfigureAwait(false);
        return true;
    }

    /// <summary>Maps a refusal of the coordinator that happened when the identities of a run were reserved, before anything was appended.</summary>
    /// <param name="error">The failure of the commit.</param>
    /// <returns>The client failure, or <see langword="null" /> when <paramref name="error" /> is not such a refusal.</returns>
    private static Exception? DefiniteRefusal(InvalidOperationException error)
    {
        if (error.Message.StartsWith(ReplicaCommitCoordinator.IdempotencyCapacityCode, StringComparison.Ordinal))
            return ServerOpContract.TooManyRequests(ReplicaCommitCoordinator.IdempotencyCapacityCode);

        // Refused at the lookup, as a reuse of the identifier.
        if (error.Message.StartsWith(ReplicaCommitCoordinator.FingerprintMismatchCode, StringComparison.Ordinal))
            return new ServerOpIdMismatchException();

        // An entry of the run has the identity of an operation the group already knows; the run is decided again from the live entries on the next attempt.
        return error.Message.StartsWith(ReplicaCommitCoordinator.BatchIdentityKnownCode, StringComparison.Ordinal)
            ? ServerOpContract.TooManyRequests(ReplicaCommitCoordinator.BatchIdentityKnownCode)
            : null;
    }

    /// <summary>Maps a tombstone whose identity the group already retains to its result.</summary>
    /// <param name="lookup">The lookup of the identity, not a miss.</param>
    /// <returns>Tombstoned for a committed operation, otherwise the failure that names why the tombstone is not appended again.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="lookup" /> is not a named lookup result.</exception>
    private static ReplicaExpiryResult RetainedExpiry(GroupIdempotencyLookup lookup) => lookup switch
    {
        GroupIdempotencyLookup.Found => ReplicaExpiryResult.Tombstoned,
        GroupIdempotencyLookup.Mismatch => ReplicaExpiryResult.Failed(new ServerOpIdMismatchException()),
        GroupIdempotencyLookup.Unresolved => ReplicaExpiryResult.Failed(ServerOpContract.CommitOutcomeUnknown()),
        _ => throw new ArgumentOutOfRangeException(nameof(lookup), lookup, "Unsupported lookup result."),
    };

    /// <summary>The results of a batch expiry and the run of tombstones they depend on.</summary>
    [Mutable]
    private sealed class ExpiryRun
    {
        private readonly List<int> _positions;

        internal ExpiryRun(int count)
        {
            Results = new ReplicaExpiryResult[count];
            Repeats = new int[count];
            Array.Fill(Repeats, -1);
            Run = [];
            _positions = [];
        }

        /// <summary>Gets, for each input key, the position of the first occurrence of a repeated key; minus one for a first occurrence.</summary>
        internal int[] Repeats { get; }

        /// <summary>Gets the result of each input key.</summary>
        internal ReplicaExpiryResult[] Results { get; }

        /// <summary>Gets the tombstones of the run, consecutive from the next log index.</summary>
        internal List<PreparedReplicaMutation> Run { get; }

        /// <summary>Adds the tombstone of the key at a position to the run.</summary>
        /// <param name="position">The position of the key.</param>
        /// <param name="tombstone">The tombstone.</param>
        internal void Add(int position, PreparedReplicaMutation tombstone)
        {
            Run.Add(tombstone);
            _positions.Add(position);
            Results[position] = ReplicaExpiryResult.Tombstoned;
        }

        /// <summary>Gives each repeated key the result of its first occurrence.</summary>
        internal void CopyRepeats()
        {
            for (var i = 0; i < Repeats.Length; i++)
            {
                if (Repeats[i] >= 0)
                    Results[i] = Results[Repeats[i]];
            }
        }

        /// <summary>Fails every key of the run.</summary>
        /// <param name="failure">The failure of the run.</param>
        internal void FailRun(Exception failure)
        {
            for (var i = 0; i < _positions.Count; i++)
                Results[_positions[i]] = ReplicaExpiryResult.Failed(failure);
        }
    }
}
