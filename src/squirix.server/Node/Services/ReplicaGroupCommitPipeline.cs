using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.Services;

/// <summary>Owner-side commit pipeline: local durable append, follower fan-out, and memory apply.</summary>
/// <remarks>
/// All calls originate from the single owning coordinator under its commit gate (ordered commit bodies, and
/// the commit-and-apply of entries a late majority or a later drive covers), except
/// <see cref="RecordLaggingReplica" />, which the coordinator also invokes from background follower
/// observation. The coordinator serializes whole commit bodies under its commit gate, and the committer
/// drives one commit at a time. For an elected tenure, after validation and storage scheduling, the local append of a run queues every entry on every follower sender,
/// overlapping replication with the local flush. The local append still waits for durability before the coordinator counts its leader acknowledgement.
/// A failure after scheduling is unconfirmed, so entries that may have reached followers never produce a definite refusal. The fan-out of the coordinator then
/// only takes the queued acknowledgements. A static leader queues its entries only after local durability, since restart reuses its term.
/// Only the commit watermark is shared across the background path and stays monotonic;
/// every other field is written solely by the serialized body. Each follower slot has a <see cref="ReplicaFollowerSender" /> that
/// owns the order of its appends: the sender never sends N+1 before the request that carries N has been answered, so a slow
/// follower is never handed N+1 ahead of N.
/// </remarks>
internal sealed class ReplicaGroupCommitPipeline : IReplicaCommitPipeline
{
    private readonly ReplicaGroupApplier _applier;
    private readonly ReplicaLaggingFollowers _lagging;
    private readonly IFollowerLog _log;
    private readonly Action _onAppendScheduled;
    private readonly string _selfId;
    private readonly ReplicaFollowerSender[] _senders;
    private readonly ReplicaSlots _slots;
    private ulong _commitIndex;
    private Task<ReplicaDurableAcknowledgement>[] _enqueued = [];
    private int _enqueuedCount;
    private ulong _enqueuedFirstIndex;
    private (OneOrMany<PreparedReplicaMutation> Run, ulong CommitIndex, bool Started) _pendingAppend;
    private PlacementAppend? _placement;
    private ulong _prevLogIndex;
    private ulong _prevLogTerm;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupCommitPipeline" /> class.</summary>
    /// <param name="applier">The committer's applier, which applies committed entries to memory in log order.</param>
    /// <param name="log">Owned group log for local durable appending.</param>
    /// <param name="senders">The senders of the follower slots, in slot order; the pipeline owns them and closes them.</param>
    /// <param name="leader">This node identifier and its slot in the group, which has no sender.</param>
    /// <param name="lagging">Demotes and queues for repair the followers that did not acknowledge an entry.</param>
    /// <param name="status">Durable log status seeding previous and commit positions.</param>
    /// <param name="term">The leader term the pipeline appends and replicates in.</param>
    internal ReplicaGroupCommitPipeline(
        ReplicaGroupApplier applier,
        IFollowerLog log,
        ReplicaFollowerSender[] senders,
        (string SelfId, int ReplicaIndex) leader,
        ReplicaLaggingFollowers lagging,
        in FollowerLogStatus status,
        ulong term)
    {
        ArgumentNullException.ThrowIfNull(applier);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(senders);
        ArgumentException.ThrowIfNullOrWhiteSpace(leader.SelfId);

        _applier = applier;
        _log = log;
        _selfId = leader.SelfId;
        _onAppendScheduled = StartPendingReplication;
        _slots = new ReplicaSlots(leader.ReplicaIndex);
        _senders = senders;
        _lagging = lagging;
        Term = term;
        VotingConfiguration = status.VotingConfiguration;
        _prevLogIndex = status.LastLogIndex;
        _prevLogTerm = status.LastLogTerm;
        _commitIndex = status.CommitIndex;
    }

    /// <summary>Initializes a value indicating whether an elected tenure prevents reuse of a lost local index in the same term after restart.</summary>
    internal bool AllowEarlyReplication { private get; init; }

    internal ReplicaEntryPolicy EntryPolicy { private get; init; }

    internal ReplicaContactProbe? ContactProbe { private get; init; }

    internal ReplicaExpiryQuorum? ExpiryQuorum { get; init; }

    /// <summary>Gets a value indicating whether a follower sender has built up a large pending queue.</summary>
    internal bool HasFollowerBacklog
    {
        get
        {
            foreach (var sender in _senders)
            {
                if (sender.HasBacklogPressure)
                    return true;
            }

            return false;
        }
    }

    /// <summary>Gets a value indicating whether the read index is delaying a foreground read.</summary>
    internal bool HasSlowRead => ReadIndex?.HasSlowRead == true;

    /// <summary>Initializes the record of the local appends, which the committer owns so it outlives this pipeline; a pipeline of its own records for itself.</summary>
    internal ReplicaLocalAppends LocalAppends { private get; init; } = new();

    /// <summary>Gets the group log index after the last entry this pipeline appended locally, or after the seeded status.</summary>
    /// <remarks>Read by the committer under its gate, between commits, once the commit that last appended has completed.</remarks>
    internal ulong NextLogIndex => _prevLogIndex + 1;

    /// <summary>Initializes the read-index rounds of an elected leader, which observe every follower reply; none for a static leader.</summary>
    /// <remarks>The pipeline closes them together with its senders.</remarks>
    internal ReplicaReadIndexRound? ReadIndex { private get; init; }

    /// <summary>Initializes the election tenure whose authorized writes may defer the commit checkpoint.</summary>
    internal ReplicaLeaderTenure? Tenure { private get; init; }

    /// <summary>Gets the leader term the pipeline appends and replicates in.</summary>
    internal ulong Term { get; }

    internal ReplicaVotingRecord? VotingConfiguration { get; }

    /// <summary>Gets the index published to concurrent reads and heartbeats.</summary>
    private ulong CurrentCommitIndex => Volatile.Read(ref _commitIndex);

    /// <inheritdoc />
    public async ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken)
    {
        // A durable majority already holds the entry. Notify catalog followers in parallel
        // with our commit checkpoint, but keep local reads and apply behind its successful flush.
        var currentTail = commitIndex == _prevLogIndex && _prevLogTerm == Term && commitIndex > CurrentCommitIndex;
        if (currentTail && _applier.Catalog != null && Tenure is { Authorized: true, Token.IsCancellationRequested: false } tenure && tenure.Term == Term)
        {
            foreach (var sender in _senders)
                _ = sender.TryEnqueueHeartbeat(commitIndex, true);
        }

        var result = await _log.AdvanceCommitAsync(commitIndex, cancellationToken).ConfigureAwait(false);
        PublishCommitIndex(in result);
    }

    /// <inheritdoc />
    public async ValueTask<bool> AdvanceWriteCommitAsync(ulong commitIndex, CancellationToken cancellationToken)
    {
        if (Tenure is not { Authorized: true, Term: > 1 } tenure || _log is not FollowerLog log)
        {
            await AdvanceCommitIndexAsync(commitIndex, cancellationToken).ConfigureAwait(false);
            return true;
        }

        await _applier.ActivationRecovery.CheckpointAsync(_applier.GroupId, _applier.AppliedIndex, cancellationToken).ConfigureAwait(false);
        var result = await log.AdvanceCommitInMemoryAsync(commitIndex, tenure.Term, cancellationToken).ConfigureAwait(false);
        PublishCommitIndex(in result);
        return false;
    }

    /// <inheritdoc />
    /// <remarks>
    /// Returns the acknowledgement task of the follower's sender for that entry, which the local append of the run already queued it
    /// on; the cancellation token is deliberately ignored, so a late acknowledgement still reaches the observation of the remaining
    /// followers. On the normal path the sender completes the entries of one request in order and the requests one after another, so
    /// the task of the last entry of the run completing means the earlier ones have completed too. That does not hold when the sender
    /// is disposed: it fails the entries still waiting at once and cancels the request in flight afterwards, so the last task can
    /// complete while earlier ones still run. A caller that needs every entry awaits them in log order. The commit itself stops at its
    /// budget while it waits for the majority.
    /// </remarks>
    /// <exception cref="InvalidOperationException">The entry is not part of the run this pipeline appended last, or the replica has no sender.</exception>
    public ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken)
    {
        var inRun = _enqueuedCount != 0 && mutation.LogIndex >= _enqueuedFirstIndex && mutation.LogIndex - _enqueuedFirstIndex < ulong.CreateChecked(_enqueuedCount);
        if (!inRun)
        {
            var message = $"Entry {mutation.LogIndex} was not appended locally by this pipeline; the last run was {_enqueuedFirstIndex}+{_enqueuedCount}.";
            return ValueTask.FromException<ReplicaDurableAcknowledgement>(new InvalidOperationException(message));
        }

        if (!_slots.IsFollower(replicaIndex) || replicaIndex < 0 || _slots.SenderOf(replicaIndex) >= _senders.Length)
            return ValueTask.FromException<ReplicaDurableAcknowledgement>(new InvalidOperationException($"Replica {replicaIndex} has no follower sender."));

        var entry = int.CreateChecked(mutation.LogIndex - _enqueuedFirstIndex);
        return new ValueTask<ReplicaDurableAcknowledgement>(_enqueued[(entry * _senders.Length) + _slots.SenderOf(replicaIndex)]);
    }

    /// <inheritdoc />
    /// <remarks>
    /// The entries go to the log as one request. Once validated frames are scheduled, every entry is queued on every follower sender in log order, each
    /// naming its predecessor, before anything else runs: queueing never waits and never throws, so an exception later in the commit
    /// cannot leave a locally appended entry unsent. The append is not atomic on disk: a crash can leave a durable prefix of the run,
    /// which recovery keeps as a tail. A rejected run changes nothing: the next index and the last-run lookup stay as they were. If a
    /// sender refuses an entry (backlog full), the rest of the run fails on that sender at once, since that follower never got the
    /// predecessor of the later entries.
    /// </remarks>
    /// <exception cref="ArgumentException"><paramref name="mutations" /> is empty.</exception>
    /// <exception cref="InvalidOperationException">The run is not dense from the next index in one term, or carries an undecodable payload, or the log refused it.</exception>
    public async ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken)
    {
        if (mutations.Count == 0)
            throw new ArgumentException("At least one entry is required.", nameof(mutations));

        var count = mutations.Count;
        var first = mutations[0];
        var entries = PrepareEntries(mutations);
        var commitIndex = _commitIndex;
        var request = new FollowerLogAppendRequest(_selfId, first.Term, _prevLogIndex, _prevLogTerm, commitIndex, entries);
        if (_placement is { } pending && (count != 1 || !ReferenceEquals(first, pending.Mutation) || !pending.Fence.Current(Tenure, _applier.Catalog?.Current)))
            throw new RangePlacementExpiredException();

        _pendingAppend = (mutations, commitIndex, false);
        try
        {
            var result = await AppendToLogAsync(request, cancellationToken).ConfigureAwait(false);
            ThrowIfRefused(in result, first.Term);

            // An already durable duplicate scheduled no frames and therefore issued no notification.
            if (!_pendingAppend.Started)
                StartPendingReplication();

            _prevLogIndex = mutations[^1].LogIndex;
            _prevLogTerm = mutations[^1].Term;
        }
        catch
        {
            if (_pendingAppend.Started)
                _ = FailedRun.ObserveFailedRunAsync(_enqueued);

            throw;
        }
        finally
        {
            _pendingAppend.Run = default;
        }
    }

    /// <inheritdoc />
    /// <remarks>Every entry the coordinator applies, its own and those a late majority commits, advances the committer's applied index.</remarks>
    public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken) => _applier.ApplyAsync(
        mutation.LogIndex,
        mutation.CanonicalPayload,
        cancellationToken,
        _log,
        mutation.Term);

    /// <inheritdoc />
    /// <remarks>Called under the commit gate and from background follower observation; it never waits and never throws.</remarks>
    public void RecordLaggingReplica(int replicaIndex, ulong logIndex) => _lagging.Record(replicaIndex, logIndex, _senders[_slots.SenderOf(replicaIndex)].NodeId);

    /// <summary>
    /// The catalog committer holds its gate until the coordinator completes. Keep admission
    /// local to one new intent, never on a recovered entry or a hot-path mutation.
    /// </summary>
    /// <param name="mutation">The prepared mutation.</param>
    /// <param name="fence">The source freeze record.</param>
    /// <returns>A scope that holds the placement binding.</returns>
    /// <exception cref="RangePlacementExpiredException">The current tenure or catalog no longer admits this mutation.</exception>
    internal IDisposable BindPlacement(PreparedReplicaMutation mutation, in RangePlacementFence fence)
    {
        var valid = _placement == null && mutation.IsControlRecord && mutation.Term == Term && EntryPolicy.IsCatalogGroup(mutation.GroupId) &&
                    fence.Current(Tenure, _applier.Catalog?.Current);
        return valid ? PlacementAppend.Bind(this, mutation, in fence) : throw new RangePlacementExpiredException();
    }

    /// <summary>Gets what a catch-up of a follower slot runs against: this pipeline, the slot's sender, the leader log and term.</summary>
    /// <param name="replicaIndex">Zero-based follower slot, never the leader slot.</param>
    /// <returns>The target.</returns>
    internal ReplicaCatchUpTarget CatchUpTargetFor(int replicaIndex) => new(replicaIndex, this, _senders[_slots.SenderOf(replicaIndex)], _log, Term);

    /// <summary>Closes every follower sender: waiting entries fail and the requests in flight are canceled.</summary>
    /// <returns>The first failure of a sender close, or <see langword="null" />; this call never throws.</returns>
    internal async ValueTask<Exception?> CloseAsync()
    {
        // Reads waiting for a round fail at once: no reply of a closed sender confirms them any more.
        ReadIndex?.Close();
        var closing = new Task<Exception?>[_senders.Length];
        for (var i = 0; i < closing.Length; i++)
            closing[i] = _senders[i].CaptureFailureAsync().AsTask();

        var failures = await Task.WhenAll(closing).ConfigureAwait(false);
        foreach (var failure in failures)
        {
            if (failure != null)
                return failure;
        }

        return null;
    }

    /// <summary>Confirms a read index for a leader read: the commit index, once a majority answered this leader in its term after it was taken.</summary>
    /// <param name="cancellationToken">Cancellation token; it ends the wait of this read only.</param>
    /// <returns>The confirmed read index.</returns>
    /// <exception cref="ServerCallException">A follower answered in a higher term (stale-term), or the pipeline closed (Unavailable); nothing was read.</exception>
    /// <exception cref="InvalidOperationException">The pipeline leads statically and confirms no read index.</exception>
    /// <remarks>Called outside the commit gate; readers that arrive while a round is in flight share the next round.</remarks>
    internal ValueTask<ulong> ConfirmReadIndexAsync(CancellationToken cancellationToken) =>
        ReadIndex?.ConfirmAsync(this, static pipeline => pipeline.CurrentCommitIndex, static pipeline => pipeline.Heartbeat(true), cancellationToken) ??
        ValueTask.FromException<ulong>(new InvalidOperationException("A pipeline of a static leader confirms no read index."));

    /// <summary>Stops admitting entries to every follower sender and waits for the queued ones to be answered.</summary>
    /// <param name="budget">The longest wait, shared by all senders.</param>
    /// <returns>A task that completes when every sender is idle or the budget elapsed.</returns>
    internal async ValueTask DrainAsync(TimeSpan budget)
    {
        var draining = new Task[_senders.Length];
        for (var i = 0; i < draining.Length; i++)
            draining[i] = _senders[i].DrainAsync(budget).AsTask();

        await Task.WhenAll(draining).ConfigureAwait(false);
    }

    /// <summary>Sends an ordered empty append when idle. Only an election tick may probe a busy sender out of band.</summary>
    /// <param name="deferWhileBusy">Whether a busy sender sends the heartbeat once it runs out of entries, as a read-index round needs.</param>
    /// <remarks>Called outside the commit gate; it never waits and never throws, and a closed sender sends nothing.</remarks>
    internal void Heartbeat(bool deferWhileBusy = false)
    {
        var commitIndex = CurrentCommitIndex;
        foreach (var sender in _senders)
        {
            if (!sender.TryEnqueueHeartbeat(commitIndex, deferWhileBusy) && !deferWhileBusy && ContactProbe != null)
                sender.ProbeBusyFollower(ContactProbe);
        }
    }

    private static ReplicaLocalAppends.Outcome Classify(in FollowerLogAppendResult result) => true switch
    {
        _ when result.Success => ReplicaLocalAppends.Outcome.Appended,
        _ when string.Equals(result.RefusalCode, FollowerLogRefusal.StaleTerm, StringComparison.Ordinal) => ReplicaLocalAppends.Outcome.Ignored,
        _ when string.Equals(result.RefusalCode, FollowerLogRefusal.NotReady, StringComparison.Ordinal) => ReplicaLocalAppends.Outcome.Refused,
        _ => ReplicaLocalAppends.Outcome.Failed,
    };

    /// <summary>Appends to the owned group log and records how the append ended.</summary>
    /// <param name="request">The append request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The result of the log.</returns>
    /// <remarks>
    /// A refusal for a stale term and an <see cref="ObjectDisposedException" /> are not counted: neither says the log cannot append. A
    /// disposed log that was drained answers not ready instead, which is counted as a refusal. Any other failure, including the budget
    /// running out while the append waits for the gate of the log, is counted.
    /// </remarks>
    private async ValueTask<FollowerLogAppendResult> AppendToLogAsync(FollowerLogAppendRequest request, CancellationToken cancellationToken)
    {
        LocalAppends.Begin();
        var outcome = ReplicaLocalAppends.Outcome.Ignored;
        try
        {
            // A static owner reuses term one after restart, so its lost local suffix must never already exist on followers.
            var result = AllowEarlyReplication
                ? await _log.AppendLeaderAsync(request, _onAppendScheduled, cancellationToken).ConfigureAwait(false)
                : await _log.AppendAsync(request, cancellationToken).ConfigureAwait(false);
            outcome = Classify(in result);
            return result;
        }
        catch (Exception error) when (error is not ObjectDisposedException)
        {
            // An append that left the log latched is a refusal that stays: the next write does not reach the log at all.
            outcome = _log.Readiness == FollowerLogReadiness.Failed ? ReplicaLocalAppends.Outcome.Refused : ReplicaLocalAppends.Outcome.Failed;
            throw;
        }
        finally
        {
            LocalAppends.End(outcome);
        }
    }

    private void EnqueueEntry(
        OneOrMany<PreparedReplicaMutation> mutations,
        Task<ReplicaDurableAcknowledgement>[] enqueued,
        int i,
        (ulong Index, ulong Term) previous,
        ulong commitIndex)
    {
        for (var sender = 0; sender < _senders.Length; sender++)
        {
            var position = (i * _senders.Length) + sender;
            if (enqueued[position] != null)
                continue;

            // A sender that already refused an earlier entry never got the predecessor of this one.
            if (i > 0 && enqueued[position - _senders.Length] is { IsFaulted: true } refused)
            {
                FailedRun.FailRemaining(enqueued, position, _senders.Length, refused);
                continue;
            }

            enqueued[position] = _senders[sender].EnqueueAsync(mutations[i], previous.Index, previous.Term, commitIndex, mutations.Count == 1);
        }
    }

    /// <summary>Queues every entry of an appended run on every sender in log order and records the run; never waits and never throws.</summary>
    /// <param name="mutations">The run.</param>
    /// <param name="commitIndex">The commit index the run carries.</param>
    private void EnqueueRun(OneOrMany<PreparedReplicaMutation> mutations, ulong commitIndex)
    {
        // The fan-out of an entry carries that very entry, so it names the predecessor, not the entry itself.
        var count = mutations.Count;
        var enqueued = new Task<ReplicaDurableAcknowledgement>[count * _senders.Length];
        var prevLogIndex = _prevLogIndex;
        var prevLogTerm = _prevLogTerm;
        for (var i = 0; i < count; i++)
        {
            EnqueueEntry(mutations, enqueued, i, (prevLogIndex, prevLogTerm), commitIndex);

            prevLogIndex = mutations[i].LogIndex;
            prevLogTerm = mutations[i].Term;
        }

        // A run is sent only once all of it is queued, so an idle sender batches it instead of sending its first entry alone.
        if (count > 1)
        {
            for (var sender = 0; sender < _senders.Length; sender++)
                _senders[sender].StartPending();
        }

        _enqueued = enqueued;
        _enqueuedFirstIndex = mutations[0].LogIndex;
        _enqueuedCount = count;
    }

    private OneOrMany<FollowerLogEntry> PrepareEntries(OneOrMany<PreparedReplicaMutation> mutations)
    {
        var groupId = EntryPolicy.IsDynamic ? _log.GroupId : string.Empty;
        var term = mutations[0].Term;
        var next = _prevLogIndex + 1;
        if (mutations.Count == 1)
            return new OneOrMany<FollowerLogEntry>(PrepareEntry(0));

        var entries = new FollowerLogEntry[mutations.Count];
        for (var i = 0; i < entries.Length; i++)
            entries[i] = PrepareEntry(i);

        return new OneOrMany<FollowerLogEntry>(entries);

        FollowerLogEntry PrepareEntry(int index)
        {
            var mutation = mutations[index];
            if (mutation.Term != term || mutation.LogIndex != next + ulong.CreateChecked(index))
                throw new InvalidOperationException("Prepared mutations must be a dense run of one term that follows the last appended entry.");

            var entry = new FollowerLogEntry(mutation.LogIndex, mutation.Term, mutation.CanonicalPayload);
            return EntryPolicy.IsWellFormed(groupId, in entry)
                ? entry
                : throw new InvalidOperationException("Prepared mutation is not permitted by the group's record format.");
        }
    }

    /// <summary>Hands a static leader's new commit index to every follower, which would otherwise see it only with the next write.</summary>
    /// <param name="result">The result of advancing the local index.</param>
    /// <exception cref="InvalidOperationException">The log refused the advance.</exception>
    /// <remarks>
    /// An elected leader heartbeats on its own schedule and sends nothing here. Each sender arms a debounce and sends one empty append
    /// only if no append carried the index by then; it never waits and never throws.
    /// </remarks>
    private void PublishCommitIndex(in FollowerLogCommitResult result)
    {
        if (!result.Success)
            throw new InvalidOperationException($"Local group commit advance was refused: {result.RefusalCode}.");

        Volatile.Write(ref _commitIndex, result.CommitIndex);
        if (ReadIndex != null)
            return;

        for (var i = 0; i < _senders.Length; i++)
            _senders[i].ScheduleCommitIndex(result.CommitIndex);
    }

    private void StartPendingReplication()
    {
        var run = _pendingAppend.Run;
        if (run.Count == 0)
            throw new InvalidOperationException("No leader append is being scheduled.");

        EnqueueRun(run, _pendingAppend.CommitIndex);
        _pendingAppend.Started = true;
    }

    private void ThrowIfRefused(in FollowerLogAppendResult result, ulong term)
    {
        if (result.Success)
            return;
        if (string.Equals(result.RefusalCode, FollowerLogRefusal.StaleTerm, StringComparison.Ordinal))
            throw new ReplicaTermSupersededException($"Local group append was refused: the log holds a term above the entry term {term}.");
        if (string.Equals(result.RefusalCode, FollowerLogRefusal.NotReady, StringComparison.Ordinal) && _log.IsDisposed)
            throw new ReplicaShutdownRefusedException(nameof(ReplicaGroupCommitPipeline));

        throw new InvalidOperationException($"Local group append was refused: {result.RefusalCode}.");
    }

    private static class FailedRun
    {
        internal static void FailRemaining(Task<ReplicaDurableAcknowledgement>[] enqueued, int position, int senderCount, Task<ReplicaDurableAcknowledgement> refused)
        {
            var failure = Task.FromException<ReplicaDurableAcknowledgement>(refused.Exception?.InnerException ?? new InvalidOperationException("Follower append was refused."));
            for (var i = position; i < enqueued.Length; i += senderCount)
                enqueued[i] = failure;
        }

        internal static async Task ObserveFailedRunAsync(Task<ReplicaDurableAcknowledgement>[] acknowledgements)
        {
            for (var index = 0; index < acknowledgements.Length; index++)
            {
                Task acknowledgement = acknowledgements[index];
                await acknowledgement.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    private sealed class PlacementAppend : IDisposable
    {
        private readonly ReplicaGroupCommitPipeline _pipeline;

        private PlacementAppend(ReplicaGroupCommitPipeline pipeline, PreparedReplicaMutation mutation, in RangePlacementFence fence)
        {
            _pipeline = pipeline;
            Mutation = mutation;
            Fence = fence;
        }

        internal RangePlacementFence Fence { get; }

        internal PreparedReplicaMutation Mutation { get; }

        public void Dispose()
        {
            if (ReferenceEquals(_pipeline._placement, this))
                _pipeline._placement = null;
        }

        internal static IDisposable Bind(ReplicaGroupCommitPipeline pipeline, PreparedReplicaMutation mutation, in RangePlacementFence fence) =>
            pipeline._placement = new PlacementAppend(pipeline, mutation, in fence);
    }
}
