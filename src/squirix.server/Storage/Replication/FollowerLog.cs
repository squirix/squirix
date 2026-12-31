using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Replication;

/// <summary>Durable, ordered follower log for a single replica group.</summary>
/// <remarks>
///     <para>
///     The log stores canonical entry bytes in an append-only file with per-frame CRC32C and publishes
///     per-group metadata (term, commit index, applied index, voted-for) through a two-slot file written in place and flushed.
///     Only the committed prefix that is not yet applied is exposed through the storage contract; the uncommitted
///     tail is retained on disk for pending-operation rebuild but is never applied to memory.
///     </para>
///     <para>
///     Advancing the applied index persists the watermark first and then releases the applied entry payloads
///     from memory; the frame offsets and terms of applied entries stay available so a divergent tail at or
///     above the committed index can still be truncated durably and applied-region term conflicts (a Leader
///     Completeness violation) can still be detected and fail readiness.
///     </para>
///     <para>
///     Append follows the following half of the consensus AppendEntries rule: previous
///     <c language="csharp">(term, log_index)</c> consistency, consecutive append without gaps, idempotent duplicate
///     acknowledgement, higher-term persistence before response, and committed-prefix conflicts fail readiness.
///     An uncommitted entry that conflicts with the leader's batch truncates the divergent tail, which is then
///     rewritten with the leader's entries before the appending is acknowledged.
///     </para>
/// </remarks>
[SuppressMessage(
    "Maintainability",
    "SQR003",
    Justification = "Snapshot and idempotency state belong to the durable follower-log lifecycle; extracting them would split its gate-owned invariants.")]
[SuppressMessage(
    "Maintainability",
    "SQR0002",
    Justification = "Each member is one gated entry point of the IFollowerLog contract; moving some to another type would take the gate with them.")]
internal sealed class FollowerLog : IFollowerLog, IFollowerLogContext
{
    private static readonly IFollowerLogFaultHooks DefaultFaults = new NoOpFaultHooks();

    private readonly FollowerLogAckRegistry _acks;
    private readonly GroupComposition _composition;
    private readonly WriteContact _contact = new();
    private readonly GroupLogDurability _durability = new();
    private readonly IFollowerLogFaultHooks _faults;

    [SuppressMessage(
        "Reliability",
        "CA2213:Disposable fields should be disposed",
        Justification =
            "A drained dispose keeps _gate open so later callers get NotReady; only a dispose past its shutdown budget disposes it to fault the callers queued behind a stuck holder.")]
    private readonly AsyncLock _gate = new();

    private readonly FollowerLogJournal _journal;
    private readonly IServerLogger _log;
    private readonly FollowerLogMirror _mirror;

    private ulong _lastLogIndex;

    /// <summary>
    /// The lifecycle bits of <see cref="FollowerLogLifecycle" />. The disposed bit is set once and never cleared; the complete bit follows the
    /// member state of the metadata. Writers hold <c language="csharp">_gate</c>; readers take no gate and read through a volatile barrier.
    /// </summary>
    private int _lifecycle;

    private GroupLogMetadata _meta;

    /// <summary>
    /// The published readiness as its raw enum value. Writers hold <c language="csharp">_gate</c>, but external
    /// pollers read <see cref="Readiness" /> without taking the gate, so every access goes through a volatile
    /// barrier and the value is never observed stale.
    /// </summary>
    private int _readiness = FollowerLogReadinessValue.Unknown;

    internal FollowerLog(
        string persistenceRoot,
        string groupId,
        GroupComposition composition,
        IServerLogger<FollowerLog> log,
        FollowerLogOptions options,
        Guid? rangeCluster = null,
        FollowerLogWriters? writers = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);
        ArgumentNullException.ThrowIfNull(composition);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(options);
        _composition = composition;
        _faults = options.FaultHooks ?? DefaultFaults;
        _log = log;
        GroupId = groupId;
        var paths = FollowerLogPaths.Create(persistenceRoot, groupId);
        var snapshot = new GroupSnapshotStore(persistenceRoot, groupId, options.MaxSnapshotBytes, _faults, rangeCluster);
        var metadata = new GroupMetadataStore(paths.MetadataPath, paths.MetadataTempPath, groupId, _faults, log) { Resources = _durability.Resources };
        _journal = new FollowerLogJournal(paths, snapshot, metadata, options.LocalNodeId)
        {
            RangeCluster = rangeCluster,
        };
        _mirror = new FollowerLogMirror(_journal, log, groupId, options.ShutdownBudget, options.ShutdownTimeProvider);
        Idempotency = new GroupIdempotencyState(
            options.IdempotencyCapacity,
            options.IdempotencyRetention ?? GroupIdempotencyState.DefaultRetention,
            options.TimeProvider,
            options.IdempotencyMinRetention,
            options.ResolveIdempotencyMaxOutcomeBytes(),
            rangeCluster != null);
        _acks = new FollowerLogAckRegistry(writers);
    }

    internal FollowerLog(string persistenceRoot, string groupId, GroupComposition composition, IServerLogger<FollowerLog> log, TimeProvider timeProvider)
        : this(persistenceRoot, groupId, composition, log, new FollowerLogOptions { TimeProvider = timeProvider, ShutdownTimeProvider = TimeProvider.System })
    {
    }

    internal FollowerLog(
        string persistenceRoot,
        string groupId,
        GroupComposition composition,
        IServerLogger<FollowerLog> log,
        IFollowerLogFaultHooks faultHooks,
        TimeProvider timeProvider)
        : this(
            persistenceRoot,
            groupId,
            composition,
            log,
            new FollowerLogOptions { FaultHooks = faultHooks, TimeProvider = timeProvider, ShutdownTimeProvider = TimeProvider.System })
    {
    }

    /// <inheritdoc />
    FollowerLogAckRegistry IFollowerLogDurability.Acks => _acks;

    /// <inheritdoc />
    ulong IFollowerLogState.CommitHint
    {
        get => _contact.Hint;
        set => _contact.ResetHint(value);
    }

    /// <inheritdoc />
    GroupLogDurability IFollowerLogDurability.Durability => _durability;

    /// <inheritdoc />
    IFollowerLogFaultHooks IFollowerLogDurability.Faults => _faults;

    public string GroupId { get; }

    /// <inheritdoc />
    GroupIdempotencyState IFollowerLog.Idempotency => Idempotency;

    /// <inheritdoc />
    GroupIdempotencyState IFollowerLogState.Idempotency => Idempotency;

    /// <inheritdoc />
    public bool IsComplete => HasLifecycle(FollowerLogLifecycle.Complete);

    /// <inheritdoc />
    public bool IsDisposed => HasLifecycle(FollowerLogLifecycle.Disposed);

    /// <inheritdoc />
    ulong IFollowerLogState.LastLogIndex
    {
        get => _lastLogIndex;
        set => AssignLastLogIndex(value);
    }

    /// <inheritdoc />
    long IFollowerLogDurability.LogLength { get; set; }

    /// <inheritdoc />
    [SuppressMessage(
        "Major Code Smell",
        "S2292:Trivial properties should be auto-implemented",
        Justification = "An explicit interface implementation cannot be auto-implemented; the state stays private to the log and its gate.")]
    GroupLogMetadata IFollowerLogState.Meta
    {
        get => _meta;
        set => AssignMetadata(in value);
    }

    public FollowerLogReadiness Readiness
    {
        get => FollowerLogReadinessValue.FromValue(Volatile.Read(ref _readiness));
        set => Volatile.Write(ref _readiness, FollowerLogReadinessValue.ToValue(value));
    }

    bool IFollowerLogContext.Refuses => Refuses;

    /// <summary>Gets the number of flushes of the group log file and of the metadata file this log completed.</summary>
    internal long FlushCount => _durability.FlushCount + Metadata.FlushCount;

    /// <summary>Gets the durable idempotency state of the replica group.</summary>
    internal GroupIdempotencyState Idempotency { get; }

    /// <summary>Gets the store of the durable group metadata.</summary>
    internal GroupMetadataStore Metadata => _journal.Metadata;

    internal GroupResourceCounters Resources => _durability.Resources;

    /// <summary>Gets the published snapshot file path, or <see langword="null" /> when none is published.</summary>
    internal string? SnapshotPath => _journal.Snapshot.SnapshotExists ? _journal.Snapshot.SnapshotPath : null;

    /// <summary>Gets a value indicating whether the log is not disposed of and its startup validation succeeded.</summary>
    /// <remarks>Callers hold <c language="csharp">_gate</c>; a finished mirror copy that failed fails the readiness here, without waiting for an unfinished one.</remarks>
    private bool IsOpen
    {
        get
        {
            if (_mirror.TakeReadinessFailure())
                Readiness = FollowerLogReadiness.Failed;

            return !IsDisposed && Readiness == FollowerLogReadiness.Ready;
        }
    }

    private bool LocalVoteDenied => _journal.Voting.RefusesLocalVote(_lastLogIndex);

    /// <summary>
    /// Gets the refusal marker of a refused call: <see cref="FollowerLogRefusal.Incomplete" /> for an open log whose copy is marked incomplete,
    /// <see cref="FollowerLogRefusal.Unseeded" /> for any other open log whose copy is not complete, otherwise <see cref="FollowerLogRefusal.NotReady" />.
    /// </summary>
    /// <remarks>Callers hold <c language="csharp">_gate</c>.</remarks>
    private string RefusalCode =>
        IsOpen && _meta.MemberState != GroupMemberState.Complete ? FollowerLogBootstrap.NotCompleteRefusal(_meta.MemberState) : FollowerLogRefusal.NotReady;

    /// <summary>Gets a value indicating whether a call that mutates the log or the applied and commit watermarks is refused.</summary>
    /// <remarks>Callers hold <c language="csharp">_gate</c>. Only a complete copy of an open log takes such a call.</remarks>
    private bool Refuses => !IsOpen || _meta.MemberState != GroupMemberState.Complete;

    /// <summary>Gets a value indicating whether a pre-vote or a vote is refused.</summary>
    /// <remarks>
    /// Callers hold <c language="csharp">_gate</c>. An incomplete copy keeps its term, its vote and its log, so it votes like a complete one; an unseeded copy lost
    /// them and does not.
    /// </remarks>
    private bool RefusesBallot => !IsOpen || _meta.MemberState is not (GroupMemberState.Complete or GroupMemberState.Incomplete);

    /// <inheritdoc />
    public async Task<string?> AcceptBootstrapOfferAsync(ReadOnlyMemory<byte> topologyFingerprint, ulong configurationGeneration, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return await FollowerLogBootstrap.AcceptOfferAsync(
            _journal,
            this,
            IsOpen,
            CaptureStatus().IsTopologyMismatch(topologyFingerprint, configurationGeneration),
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FollowerLogAppliedResult> AdvanceAppliedAsync(ulong appliedIndex, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        return Refuses
            ? new FollowerLogAppliedResult(false, RefusalCode, _meta.LastAppliedIndex)
            : await FollowerLogAppend.AdvanceAppliedMonotonicAsync(_journal, this, appliedIndex, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<FollowerLogCommitResult> AdvanceCommitAsync(ulong commitIndex, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        if (Refuses)
            return new FollowerLogCommitResult(false, RefusalCode, _meta.CommitIndex);

        // The apply loop persists a leader's commit hint under the same gate as the next append.
        // Only that exact, verified hint can sustain contact. A local commit cannot do so.
        var publish = commitIndex > _meta.CommitIndex && _contact.BeginCommit(commitIndex, _meta.CurrentTerm);
        try
        {
            return await FollowerLogAppend.AdvanceCommitMonotonicAsync(_journal, this, commitIndex, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            if (publish)
                _contact.End();
        }
    }

    /// <inheritdoc />
    public Task<FollowerLogAppendResult> AppendAsync(FollowerLogAppendRequest request, CancellationToken cancellationToken) => AppendCoreAsync(request, null, cancellationToken);

    /// <inheritdoc />
    public async Task<FollowerLogAppendResult> AppendAsync(
        FollowerLogAppendRequest request,
        ReadOnlyMemory<byte> topologyFingerprint,
        ulong configurationGeneration,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request.LeaderNodeId);

        AsyncLockHolder lockGuard;
        try
        {
            lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException ex)
        {
            // The gate is disposed by a dispose that gave up on its holder: this append never ran, so nothing of it was scheduled.
            throw new ReplicaShutdownRefusedException(nameof(FollowerLog), ex);
        }

        using (lockGuard)
        {
            var conflicts = request.EffectiveVoting is { } voting &&
                            (voting.Term > request.CurrentTerm || !voting.CanVote(request.LeaderNodeId) || _journal.Voting.ConflictsWith(voting, _meta.CommitIndex));
            return conflicts || CaptureStatus().IsTopologyMismatch(topologyFingerprint, configurationGeneration)
                ? new FollowerLogAppendResult(false, FollowerLogRefusal.TopologyMismatch, _meta.CurrentTerm, _lastLogIndex)
                : await AppendLockedAsync(request, cancellationToken, enforceVoting: true).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public Task<FollowerLogAppendResult> AppendLeaderAsync(FollowerLogAppendRequest request, Action onScheduled, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(onScheduled);
        return AppendCoreAsync(request, onScheduled, cancellationToken);
    }

    /// <inheritdoc />
    public async Task<string?> BeginStateInstallAsync(
        StateInstallLeader leader,
        ulong index,
        ReadOnlyMemory<byte> fingerprint,
        ulong generation,
        GroupSnapshot snapshot,
        CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return await FollowerLogStateInstall.BeginAsync(
            _journal,
            this,
            IsOpen,
            CaptureStatus().IsTopologyMismatch(fingerprint, generation),
            (leader, index, snapshot),
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    void IFollowerLog.BindRangeCapture(Guid cluster, Func<ulong, ReadOnlyMemory<byte>> capture)
    {
        if (_journal.RangeCluster != cluster)
            throw new InvalidDataException("A range snapshot provider belongs to another cluster.");

        _journal.RangeCapture = capture;
    }

    /// <inheritdoc />
    public async Task<(GroupCompactionOutcome Outcome, GroupSnapshotCompaction? Capture)> CaptureCompactionAsync(ulong index, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return Refuses ? (GroupCompactionOutcome.NotReady, null) : FollowerLogSnapshot.CaptureCompaction(_journal, this, index);
    }

    /// <inheritdoc />
    public async Task<GroupSnapshotCapture> CaptureSnapshotAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return FollowerLogStateInstall.Capture(_journal, this, IsOpen);
    }

    /// <inheritdoc />
    public async Task<FollowerLogVoteResult> CheckPreVoteAsync(ElectionVoteRequest request, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(request.CandidateId);
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        // Term one belongs to the static provisional leader, so no election may run for it or below.
        return (RefusesBallot, request.Term <= 1UL) switch
        {
            (true, _) => new FollowerLogVoteResult(false, RefusalCode, _meta.CurrentTerm),
            (false, true) => new FollowerLogVoteResult(false, FollowerLogRefusal.StaleTerm, _meta.CurrentTerm),
            (false, false) when LocalVoteDenied => new FollowerLogVoteResult(false, FollowerLogRefusal.NotMember, _meta.CurrentTerm),
            (false, false) => FollowerLogElection.CheckPreVote(_journal, this, in request),
        };
    }

    /// <inheritdoc />
    public async Task<GroupCompactionOutcome> CompactPreparedAsync(
        GroupSnapshotCompaction capture,
        GroupSnapshotCheckpointStore.PreparedSnapshot prepared,
        CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return Refuses
            ? GroupCompactionOutcome.NotReady
            : await FollowerLogSnapshot.CompactPreparedAsync(_journal, this, capture, prepared, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<GroupCompactionOutcome> CompactThroughAsync(ulong index, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        return Refuses ? GroupCompactionOutcome.NotReady : await FollowerLogSnapshot.CompactThroughAsync(_journal, this, index, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task CompleteBootstrapAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        await FollowerLogBootstrap.CompleteOwnerAsync(_journal, this, IsOpen, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<string?> CompleteIfOfferedAsync(ReadOnlyMemory<byte> topologyFingerprint, ulong configurationGeneration, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return await FollowerLogBootstrap.CompleteIfOfferedAsync(
            _journal,
            this,
            IsOpen,
            CaptureStatus().IsTopologyMismatch(topologyFingerprint, configurationGeneration),
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<GroupSnapshotInstallResult> CompleteStateInstallAsync(GroupSnapshot snapshot, StateInstallLeader leader, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return await FollowerLogStateInstall.CompleteAsync(_journal, this, IsOpen, snapshot, leader, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if ((Interlocked.Or(ref _lifecycle, FollowerLogLifecycle.Disposed) & FollowerLogLifecycle.Disposed) != 0)
            return;

        await _journal.WalShutdown.CancelAsync().ConfigureAwait(false);

        // A durable flush cannot be canceled and may never return on a stalled disk, so the drain is bounded. On
        // expiry the in-flight waiter is faulted with ObjectDisposedException, the callers queued behind the stuck
        // holder are released by disposing the gate, and the handle, its worker thread and the holder are leaked
        // loudly: the handle is never closed under a running flush. Not throwing keeps the host disposing the rest.
        var acquired = await _mirror.AcquireDrainedGateAsync(_gate, _acks).ConfigureAwait(false);
        if (acquired is not { } lockGuard)
            return;

        using (lockGuard)
        {
            // Closing the registry makes a later durable operation fail fast instead of parking on a closed handle.
            _acks.Dispose();
            _journal.Dispose();
            _durability.Dispose();
            _journal.Metadata.Dispose();
            _ = FileEx.TryDeleteFile(_journal.Paths.MetadataTempPath);
        }
    }

    /// <inheritdoc />
    public async ValueTask<(FollowerLogStatus Status, bool CanCommit)> GetCommitReadinessAsync(ulong term, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return FollowerLogRead.GetCommitReadiness(_journal, this, term);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<FollowerLogEntry>> GetCommittedEntriesAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        _faults.OnBeforeMemoryApply();
        return _journal.CollectCommittedEntries(_meta.CommitIndex, _meta.LastAppliedIndex);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<FollowerLogEntry>> GetCommittedEntriesAsync(ulong afterIndex, int maxCount, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxCount);
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        _faults.OnBeforeMemoryApply();
        return _journal.CollectCommittedRange(afterIndex, _meta.CommitIndex, maxCount);
    }

    /// <inheritdoc />
    public async ValueTask<FollowerLogTail> GetLeaderTailAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        // One gate acquisition: a commit advancing between the status and the tail would pair the status with a shorter tail.
        return FollowerLogRead.GetLeaderTail(_journal, this);
    }

    /// <inheritdoc />
    async ValueTask<FollowerLogRetention> IFollowerLog.GetRetentionAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return FollowerLogRead.GetRetention(_journal, this);
    }

    /// <inheritdoc />
    public async ValueTask<FollowerLogStatus> GetStatusAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return CaptureStatus();
    }

    /// <inheritdoc />
    public async ValueTask<ulong> GetTermAtAsync(ulong logIndex, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return FollowerLogRead.GetTerm(_journal, this, logIndex);
    }

    /// <inheritdoc />
    public async ValueTask<ulong> GetTermStartAsync(ulong logIndex, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return _journal.GetTermStart(logIndex, cancellationToken);
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<FollowerLogEntry>> GetUncommittedTailAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return _journal.CollectUncommittedTail(_meta.CommitIndex);
    }

    /// <summary>Latches the log failed after an append whose frames may have reached the disk, and logs it.</summary>
    /// <param name="cause">The failure of the write, the flush, or the index update.</param>
    void IFollowerLogContext.LatchAppendUnconfirmed(Exception cause)
    {
        Readiness = FollowerLogReadiness.Failed;
        ReplicaFollowerLog.FollowerLogAppendUnconfirmed(_log, cause, GroupId);
    }

    void IFollowerLogContext.LatchTruncateUnconfirmed(Exception cause)
    {
        Readiness = FollowerLogReadiness.Failed;
        ReplicaFollowerLog.FollowerLogTruncateUnconfirmed(_log, cause, GroupId);
    }

    /// <inheritdoc />
    public async Task<ulong> ObserveTermAsync(ulong term, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return await FollowerLogElection.ObserveTermAsync(_journal, this, term, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task<GroupSnapshotCheckpointStore.PreparedSnapshot?> PrepareCompactionAsync(GroupSnapshotCompaction capture, CancellationToken cancellationToken) =>
        FollowerLogSnapshot.PrepareCompactionAsync(_journal, this, _gate, capture, cancellationToken);

    /// <inheritdoc />
    /// <remarks>
    /// The read runs under the log gate, so no truncation or compaction moves a frame meanwhile; payloads released from memory after they
    /// were applied are read back from their retained frames, so every entry comes from disk and is checked against its frame checksum.
    /// </remarks>
    public async Task<FollowerLogEntriesRead> ReadEntriesAsync(ulong fromIndex, int maxCount, CancellationToken cancellationToken, long maxPayloadBytes = long.MaxValue)
    {
        ArgumentOutOfRangeException.ThrowIfZero(fromIndex);
        ArgumentOutOfRangeException.ThrowIfNegative(maxCount);
        ArgumentOutOfRangeException.ThrowIfNegative(maxPayloadBytes);
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return IsDisposed || Readiness != FollowerLogReadiness.Ready
            ? throw new InvalidOperationException($"Replica group '{GroupId}' log is not ready to read its entries.")
            : await FollowerLogRead.ReadRangeAsync(_journal, this, fromIndex, maxCount, maxPayloadBytes, cancellationToken).ConfigureAwait(false);
    }

    async ValueTask<RangeGroupImage?> IFollowerLog.ReadRangeImageAsync(CancellationToken token)
    {
        using var guard = await _gate.LockAsync(token).ConfigureAwait(false);
        if (!IsOpen || _journal.RangeCluster == null)
            throw new InvalidOperationException("Range recovery requires an open range WAL.");

        var baseline = _journal.SnapshotBaseline;
        if (baseline.LastIncludedIndex == 0)
            return null;

        var image = RangeGroupImage.ReadBaseline(baseline.RangeImage);
        var invalid = image.Cluster != _journal.RangeCluster || !string.Equals(image.Group.ToString("N"), GroupId, StringComparison.Ordinal) ||
                      image.Configuration != baseline.VotingConfiguration?.Index || image.Applied != new HandoffLogPosition(baseline.LastIncludedIndex, baseline.LastIncludedTerm);
        return invalid ? throw new InvalidDataException("The range image differs from the recovered WAL boundary.") : image;
    }

    /// <inheritdoc />
    public async Task<FollowerLogVoteResult> RequestVoteAsync(ElectionVoteRequest request, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(request.CandidateId);
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        // Term one belongs to the static provisional leader: a request for it or below can never win and must not persist a vote.
        return (RefusesBallot, request.Term <= 1UL) switch
        {
            (true, _) => new FollowerLogVoteResult(false, RefusalCode, _meta.CurrentTerm),
            (false, true) => new FollowerLogVoteResult(false, FollowerLogRefusal.StaleTerm, _meta.CurrentTerm),
            (false, false) when LocalVoteDenied => new FollowerLogVoteResult(false, FollowerLogRefusal.NotMember, _meta.CurrentTerm),
            (false, false) => await FollowerLogElection.RequestVoteAsync(_journal, this, request, cancellationToken).ConfigureAwait(false),
        };
    }

    /// <summary>
    /// Installs the snapshot baseline without pruning the retained indexes. Reserved for paths whose index
    /// lifecycle is owned separately: snapshot publication retains the covered prefix until the applied watermark
    /// releases it, while recovery and installation rebuild both indexes from the retained tail afterward.
    /// </summary>
    /// <param name="baseline">The restored snapshot baseline.</param>
    void IFollowerLogContext.RestoreBaseline(SnapshotBaseline baseline)
    {
        _journal.RestoreBaseline(baseline);
        PublishContactVoters();
    }

    /// <inheritdoc />
    /// <remarks>
    /// Applied payloads are released from memory, but their frame offsets are kept, so the frames are read back from the file under the
    /// gate, which keeps truncation and compaction from moving them meanwhile.
    /// </remarks>
    public async Task<int> VisitRecentCommittedAsync(int maxCount, Func<ulong, ulong, ReadOnlyMemory<byte>, bool> visit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxCount);
        ArgumentNullException.ThrowIfNull(visit);
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        return IsDisposed || Readiness != FollowerLogReadiness.Ready
            ? throw new InvalidOperationException($"Replica group '{GroupId}' log is not ready to read its committed entries.")
            : await GroupLogFrameReader.VisitAsync(_journal.LogPath, _journal.RecentCommittedFrames(_meta.CommitIndex, maxCount), visit, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Releases memory for a projection recoverable from a durable checkpoint and committed log frames.</summary>
    /// <remarks>The next metadata write includes the index. Frame offsets remain available until a snapshot covers the prefix.</remarks>
    /// <param name="index">Last applied index covered by the durable projection.</param>
    /// <param name="cancellationToken">Cancels acquisition of the log gate.</param>
    /// <returns>Whether the log can accept the durable boundary.</returns>
    internal async ValueTask<bool> AcceptDurableProjectionAsync(ulong index, CancellationToken cancellationToken)
    {
        using var guard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        if (Refuses || index > _meta.CommitIndex || index > Metadata.DurableCommitIndex)
            return false;

        if (index > _meta.LastAppliedIndex)
        {
            _meta = _meta with { LastAppliedIndex = index };
            _journal.ReleaseAppliedEntries(index);
        }

        return true;
    }

    /// <summary>Records the configured topology in metadata that carries none yet, and refuses a log written for another topology.</summary>
    /// <param name="fingerprint">The configured topology fingerprint.</param>
    /// <param name="generation">The configured configuration generation.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the metadata records the configured topology.</returns>
    /// <exception cref="InvalidDataException">The log was written for a different topology fingerprint or a newer configuration generation.</exception>
    /// <remarks>
    /// Without a recorded topology every topology check compares against nothing until the first snapshot, so a follower would accept
    /// appends from a leader of another topology and a restart would apply entries for keys this node may no longer own.
    /// </remarks>
    internal async Task AdoptTopologyAsync(ReadOnlyMemory<byte> fingerprint, ulong generation, CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        ObjectDisposedException.ThrowIf(IsDisposed, this);

        if (CaptureStatus().IsTopologyMismatch(fingerprint, generation))
        {
            throw new InvalidDataException(
                $"Replica group '{GroupId}' log was written for a different topology (stored fingerprint {Convert.ToHexString(_meta.TopologyFingerprint.Span)} " +
                $"generation {_meta.ConfigurationGeneration.ToString(CultureInfo.InvariantCulture)}, configured fingerprint {Convert.ToHexString(fingerprint.Span)} " +
                $"generation {generation.ToString(CultureInfo.InvariantCulture)}); applying it could write keys this node no longer owns. " +
                "Run 'squirix-server doctor' to inspect the data directory.");
        }

        if (!_meta.TopologyFingerprint.IsEmpty)
            return;

        byte[] owned = [.. fingerprint.Span];
        var candidate = _meta with { TopologyFingerprint = owned, ConfigurationGeneration = generation };
        await StoreMetaAsync(candidate, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Publishes an elected leader's quorum-confirmed index in memory for later checkpointing.</summary>
    /// <param name="commitIndex">The quorum-confirmed index.</param>
    /// <param name="term">The authorized leader's term.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The current commit index or the reason for refusal.</returns>
    internal async Task<FollowerLogCommitResult> AdvanceCommitInMemoryAsync(ulong commitIndex, ulong term, CancellationToken cancellationToken)
    {
        using var guard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        if (Refuses || commitIndex > _lastLogIndex)
            return new FollowerLogCommitResult(false, FollowerLogRefusal.NotReady, _meta.CommitIndex);
        if (term <= 1 || term != _meta.CurrentTerm)
            return new FollowerLogCommitResult(false, FollowerLogRefusal.StaleTerm, _meta.CommitIndex);

        if (commitIndex <= _meta.CommitIndex)
            return new FollowerLogCommitResult(true, string.Empty, _meta.CommitIndex);
        _meta = _meta with { CommitIndex = commitIndex };
        PublishContactVoters();
        _faults.OnCommitAdvanced();
        return new FollowerLogCommitResult(true, string.Empty, _meta.CommitIndex);
    }

    /// <summary>Checks local voting rights without waiting for a journal write.</summary>
    /// <param name="leaderId">Authenticated sender.</param>
    /// <returns>Whether the sender can lead under the local log or committed configuration.</returns>
    internal bool AcceptsHeartbeatFrom(string leaderId)
    {
        lock (_contact.Sync)
            return _contact.Voters.Latest?.CanVote(leaderId) == true || _contact.Voters.Committed?.CanVote(leaderId) == true;
    }

    /// <summary>Pins the source of a validated append or its commit marker while recording contact.</summary>
    /// <param name="write">The active write, or the default value when the log cannot renew contact.</param>
    /// <returns>A scope that excludes write publication and removal. Never acquire the journal gate inside it.</returns>
    internal Lock.Scope InspectActiveWrite(out (string? Leader, ulong Term, ReplicaVotingRecord? Voting) write)
    {
        var guard = _contact.Sync.EnterScope();
        write = !IsDisposed && IsComplete && Readiness == FollowerLogReadiness.Ready ? _contact.Active : default;
        return guard;
    }

    /// <summary>Opens the group log, running startup validation and recovering only the committed prefix.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the group log is open and ready.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the group is not part of the local static composition. No storage directory is created.</exception>
    /// <exception cref="InvalidDataException">Thrown when metadata or a committed log frame is corrupt; readiness is set to <see cref="FollowerLogReadiness.Failed" />.</exception>
    internal async Task OpenAsync(CancellationToken cancellationToken)
    {
        using var lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);

        if (!_composition.Contains(GroupId))
            throw new InvalidOperationException($"Group '{GroupId}' is not part of the local static composition.");

        _ = await DirectoryEx.CreateDirectoryAsync(_journal.Paths.GroupDirectory, cancellationToken: cancellationToken).ConfigureAwait(false);
        _ = FileEx.TryDeleteFile(_journal.Paths.MetadataTempPath);

        await FollowerLogDurable.DrainStagedWalAsync(_journal, cancellationToken).ConfigureAwait(false);
        _journal.PreparedWal = default;
        await FollowerLogStartup.OpenGroupAsync(_journal, this, cancellationToken).ConfigureAwait(false);
        if (_meta.MemberState != GroupMemberState.Complete)
            ReplicaFollowerLog.FollowerLogOpenedNotComplete(_log, GroupId, _meta.MemberState == GroupMemberState.Unseeded ? "unseeded" : "incomplete");
    }

    private async Task<FollowerLogAppendResult> AppendCoreAsync(FollowerLogAppendRequest request, Action? onScheduled, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request.LeaderNodeId);

        // Payload ownership is materialized lazily: the caller is blocked on this appending, so validation
        // reads its buffer directly and only entries that will actually hit disk are copied (inside
        // AppendVerifiedBatchAsync, synchronously after PrepareAppendBatch and before any await).
        AsyncLockHolder lockGuard;
        try
        {
            lockGuard = await _gate.LockAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException ex)
        {
            // The gate is disposed by a dispose that gave up on its holder: this append never ran, so nothing of it was scheduled.
            throw new ReplicaShutdownRefusedException(nameof(FollowerLog), ex);
        }

        using (lockGuard)
            return await AppendLockedAsync(request, cancellationToken, onScheduled).ConfigureAwait(false);
    }

    /// <summary>Appends a batch after the readiness, term, and consistency checks.</summary>
    /// <param name="request">The appending request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="onScheduled">Optional notification after frames are handed to storage.</param>
    /// <param name="enforceVoting">Whether the append is from an authenticated remote leader.</param>
    /// <returns>The outcome of the appending attempt.</returns>
    /// <exception cref="ReplicaShutdownRefusedException">The shutdown refused or cut the term write, so no frame was scheduled.</exception>
    /// <remarks>Callers hold <c language="csharp">_gate</c>.</remarks>
    private async Task<FollowerLogAppendResult> AppendLockedAsync(
        FollowerLogAppendRequest request,
        CancellationToken cancellationToken,
        Action? onScheduled = null,
        bool enforceVoting = false)
    {
        if (Refuses)
            return new FollowerLogAppendResult(false, RefusalCode, _meta.CurrentTerm, _lastLogIndex);

        if (enforceVoting && _journal.Voting.At(_lastLogIndex)?.CanVote(request.LeaderNodeId) == false &&
            _journal.Voting.At(_meta.CommitIndex)?.CanVote(request.LeaderNodeId) == false)
            return new FollowerLogAppendResult(false, FollowerLogRefusal.NotMember, _meta.CurrentTerm, _lastLogIndex);

        FollowerLogAppendResult? termError;
        try
        {
            termError = await FollowerLogAppend.AdvanceTermIfHigherAsync(_journal, this, request, cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException ex)
        {
            // The term write was refused or cut by the shutdown, and the frames of the entries are scheduled only after it succeeds.
            throw new ReplicaShutdownRefusedException(nameof(FollowerLog), ex);
        }

        if (termError != null)
            return termError.Value;

        var consistencyError = FollowerLogAppend.VerifyPreviousLogConsistency(_journal, this, in request);
        if (consistencyError != null)
            return consistencyError.Value;

        var error = FollowerLogAppend.PrepareAppendBatch(_journal, this, in request, out var toAppend, out var truncateAtIndex);
        if (error != null)
            return error.Value;

        // Only a verified remote append can vouch for a heartbeat. The log gate pins its durable term
        // through the write. The contact lock never spans I/O or exposes an unflushed position.
        var publish = enforceVoting && request.EffectiveVoting != null && toAppend != null;
        if (publish)
            _contact.BeginAppend(in request);

        try
        {
            var before = _contact.Hint;
            var result = await FollowerLogAppend.AppendVerifiedBatchAsync(_journal, this, request, toAppend, truncateAtIndex, cancellationToken, onScheduled).ConfigureAwait(false);
            if (enforceVoting && result.Success && _contact.Hint > before)
                _contact.RememberSource(in request);

            return result;
        }
        finally
        {
            if (publish)
                _contact.End();
        }
    }

    private void AssignLastLogIndex(ulong index)
    {
        _lastLogIndex = index;
        PublishContactVoters();
    }

    private void AssignMetadata(in GroupLogMetadata candidate)
    {
        var previous = _meta.CommitIndex;
        FollowerLogLifecycle.Assign(ref _meta, ref _lifecycle, in candidate);
        if (candidate.CommitIndex != previous)
            PublishContactVoters();
    }

    /// <summary>Builds the status of the durable log state.</summary>
    /// <returns>The durable log status.</returns>
    /// <remarks>Callers hold <c language="csharp">_gate</c>.</remarks>
    private FollowerLogStatus CaptureStatus() => FollowerLogRead.CaptureStatus(_journal, this);

    /// <summary>Reads one lifecycle bit through a volatile barrier, without <c language="csharp">_gate</c>.</summary>
    /// <param name="bit">The bit of <see cref="FollowerLogLifecycle" /> to read.</param>
    /// <returns><see langword="true" /> when the bit is set.</returns>
    private bool HasLifecycle(int bit) => (Volatile.Read(ref _lifecycle) & bit) != 0;

    /// <summary>Publishes the immutable voter records under the journal gate so heartbeats never need that gate.</summary>
    private void PublishContactVoters()
    {
        var latest = _journal.Voting.At(_lastLogIndex);
        var committed = _journal.Voting.At(_meta.CommitIndex);
        if (ReferenceEquals(latest, _contact.Voters.Latest) && ReferenceEquals(committed, _contact.Voters.Committed))
            return;

        lock (_contact.Sync)
            _contact.Voters = (latest, committed);
    }

    /// <summary>Persists new metadata durably and only then makes it the metadata of the log.</summary>
    /// <param name="candidate">The new metadata.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes once the metadata is durable and current.</returns>
    /// <remarks>Runs under the log gate. A failed write leaves the metadata as it was; it fails the readiness unless it was canceled or faulted by a dispose.</remarks>
    private async Task StoreMetaAsync(GroupLogMetadata candidate, CancellationToken cancellationToken)
    {
        await FollowerLogAppend.PersistMetaOrFailReadinessAsync(_journal, this, candidate, cancellationToken).ConfigureAwait(false);
        AssignMetadata(in candidate);
    }

    /// <summary>The journal gate owns the hint and its source. Heartbeats only inspect active writes and voters under Sync.</summary>
    private sealed class WriteContact
    {
        private (string? Leader, ulong Term, ReplicaVotingRecord? Voting) _source;

        internal (string? Leader, ulong Term, ReplicaVotingRecord? Voting) Active { get; private set; }

        internal ulong Hint { get; private set; }

        internal Lock Sync { get; } = new();

        internal (ReplicaVotingRecord? Latest, ReplicaVotingRecord? Committed) Voters { get; set; }

        internal void BeginAppend(in FollowerLogAppendRequest request)
        {
            lock (Sync)
                Active = (request.LeaderNodeId, request.CurrentTerm, request.EffectiveVoting);
        }

        internal bool BeginCommit(ulong index, ulong term)
        {
            if (index != Hint || term != _source.Term || _source.Voting == null || !ReplicaVotingRecord.Matches(_source.Voting, Voters.Latest))
                return false;

            lock (Sync)
                Active = _source;

            return true;
        }

        internal void End()
        {
            lock (Sync)
                Active = default;
        }

        internal void RememberSource(in FollowerLogAppendRequest request) => _source = (request.LeaderNodeId, request.CurrentTerm, request.EffectiveVoting);

        internal void ResetHint(ulong index)
        {
            // Snapshot installation can replace the hint without receiving an append.
            Hint = index;
            _source = default;
        }
    }

    /// <summary>No-op fault hooks used when none are supplied.</summary>
    [Immutable]
    private sealed class NoOpFaultHooks : IFollowerLogFaultHooks
    {
        public void OnBeforeMemoryApply()
        {
        }

        public void OnCommitAdvanced()
        {
        }

        public void OnFlushed()
        {
        }

        public void OnFrameWritten()
        {
        }

        public void OnFramesScheduling()
        {
        }

        public void OnMetaPublishing()
        {
        }

        public void OnSnapshotPublishing()
        {
        }
    }
}
