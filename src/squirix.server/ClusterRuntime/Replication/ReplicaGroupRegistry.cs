using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Owns the durable follower logs and participation gates for every replica group of one node.</summary>
/// <remarks>
/// One log exists per group; the same log serves local owner appends and follower replication appends.
/// Logs are created and opened explicitly through <see cref="OpenAsync" /> (usually from node startup).
/// Before that every lookup fails closed: unknown groups are refused and the gates are unavailable.
/// </remarks>
internal sealed class ReplicaGroupRegistry : IAsyncDisposable
{
    private readonly GroupComposition _composition;
    private readonly ulong _generation;
    private readonly AsyncLock _groupChanges = new();
    private readonly string[] _groupIds;
    private readonly IServerLogger<ReplicaGroupRegistry> _log;
    private readonly IServerLoggerFactory _loggerFactory;
    private readonly FollowerLogOptions _options;
    private readonly int _replicaCount;
    private readonly string _root;
    private readonly FollowerLogWriters _writers = new();
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _disposed;
    private FrozenDictionary<string, GroupState>? _groups;
    private int _opened;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupRegistry" /> class.</summary>
    /// <param name="root">Exclusive node data directory owning the group storage.</param>
    /// <param name="groupIds">Replica group identifiers served by this node.</param>
    /// <param name="replicaCount">Fixed replica count shared by every group.</param>
    /// <param name="fingerprint">Static topology fingerprint shared by the replica set.</param>
    /// <param name="generation">Static configuration generation shared by the replica set.</param>
    /// <param name="loggerFactory">Factory creating the logger handed to every group log.</param>
    /// <param name="options">Follower log options applied to every group log.</param>
    /// <exception cref="ArgumentException">Thrown when a group identifier is missing or duplicated.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the replica count is out of range.</exception>
    internal ReplicaGroupRegistry(
        string root,
        IReadOnlyList<string> groupIds,
        int replicaCount,
        ReadOnlyMemory<byte> fingerprint,
        ulong generation,
        IServerLoggerFactory loggerFactory,
        FollowerLogOptions options)
    {
        ArgumentException.ThrowIfNullOrEmpty(root);
        ArgumentNullException.ThrowIfNull(groupIds);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        ArgumentNullException.ThrowIfNull(options);
        if (replicaCount < 1 || replicaCount > PolicyOptions.MaxReplicaCount)
            throw new ArgumentOutOfRangeException(nameof(replicaCount), replicaCount, "Replica count is out of range.");
        ValidateGroupIds(groupIds);
        if (fingerprint.IsEmpty)
            throw new ArgumentException("Topology fingerprint must not be empty.", nameof(fingerprint));

        _root = root;
        _groupIds = [.. groupIds];
        _composition = GroupComposition.Create(_groupIds);
        _replicaCount = replicaCount;
        TopologyFingerprint = fingerprint;
        _generation = generation;
        _loggerFactory = loggerFactory;
        _log = loggerFactory.CreateLogger<ReplicaGroupRegistry>();
        _options = options;
    }

    /// <summary>Gets or initializes the election timing of every group; the defaults unless set.</summary>
    internal ElectionTimerOptions Election { get; init; } = new();

    /// <summary>Gets or initializes the node clock used by elections and voter time observations.</summary>
    internal required TimeProvider ElectionClock { get; init; }

    internal ReplicaEntryPolicy EntryPolicy { get; init; }

    internal bool ExplicitMetadataGenesis { get; init; }

    internal Task GroupAdded => Volatile.Read(ref _changed).Task;

    /// <summary>Gets the replica group identifiers served by this node.</summary>
    /// <returns>The group identifiers fixed at construction.</returns>
    internal IReadOnlyList<string> GroupIds => ExplicitMetadataGenesis && Volatile.Read(ref _groups) is { } groups ? groups.Keys : _groupIds;

    internal string? LocalNodeId => _options.LocalNodeId;

    internal ImmutableArray<string> MetadataGenesisVoters { get; init; }

    /// <summary>Gets the record of the peers that asked this node for a replica status or offered it a place in a first start, which wakes the first start of the group this node owns.</summary>
    internal ReplicaPeerContact PeerContact { get; } = new();

    /// <summary>Gets or initializes a value indicating whether a leader elected in a served group fences its reads with a read index; off unless set.</summary>
    internal bool QuorumReads { get; init; }

    internal ReadOnlyMemory<byte> TopologyFingerprint { get; }

    private FrozenDictionary<string, GroupState> OpenedGroups => Volatile.Read(ref _groups) ?? ThrowNotOpened();

    /// <inheritdoc />
    /// <remarks>
    /// The logs are disposed concurrently, so they share one shutdown budget instead of stacking theirs, and a log stuck in a
    /// flush neither delays nor hides the disposal of the others; each log reports its own leak. Every log is disposed even when
    /// another fails, and such a failure surfaces only after all of them finished.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        using var writers = _writers;
        FrozenDictionary<string, GroupState>? groups;
        using (await _groupChanges.LockAsync(CancellationToken.None).ConfigureAwait(false))
            groups = Volatile.Read(ref _groups);
        _groupChanges.Dispose();
        if (groups == null)
            return;

        var logs = groups.Values;
        var disposals = new Task[logs.Length];
        for (var i = 0; i < logs.Length; i++)
            disposals[i] = logs[i].DisposeAsync().AsTask();

        await Task.WhenAll(disposals).ConfigureAwait(false);
    }

    internal async Task AddCatalogGroupAsync(
        CatalogGroupPlacement? placement,
        CancellationToken token,
        (CatalogCheckpoint View, Func<IFollowerLog, CancellationToken, Task> Attach)? metadata = null,
        bool restoreStartupPreference = false)
    {
        if (!ExplicitMetadataGenesis || LocalNodeId is not { } local)
            throw new InvalidOperationException("Opening a group requires a committed local replica assignment.");

        if (metadata is { View: var committed })
        {
            if (!string.Equals(CatalogMetadataLearners.Pending(committed.MetadataLearners)?.Plan.CandidateNodeId, local, StringComparison.Ordinal) &&
                committed.MetadataVoting?.CanVote(local) != true)
                throw new InvalidOperationException("Opening a metadata learner requires a committed local assignment.");
        }
        else if (placement?.IsAssigned(local) != true)
        {
            throw new InvalidOperationException("Opening a data group requires a committed local replica assignment.");
        }

        var plan = placement?.Plan;
        var groupId = plan?.StorageId ?? CatalogLogCommand.GroupId;

        // Later replacements move earlier promotions into history. Only original voters
        // may ever seed genesis, even when the most recent learner is another node.
        var learner = metadata != null || plan?.Voters.AsSpan().Contains(local) == false;
        using var guard = await _groupChanges.LockAsync(token).ConfigureAwait(false);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        var groups = OpenedGroups;
        if (groups.ContainsKey(groupId))
            return;

        var opened = await OpenGroupAsync(groupId, token, plan, learner, restoreStartupPreference).ConfigureAwait(false);
        try
        {
            if (metadata is { Attach: var attach })
                await attach(opened.Log, token).ConfigureAwait(false);

            var updated = new Dictionary<string, GroupState>(groups, StringComparer.Ordinal) { [groupId] = opened };
            Volatile.Write(ref _groups, updated.ToFrozenDictionary(StringComparer.Ordinal));
            Interlocked.Exchange(ref _changed, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).SetResult();
        }
        catch
        {
            await opened.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>Gets the signal that wakes the apply loop of a served group.</summary>
    /// <param name="id">Replica group identifier.</param>
    /// <returns>The apply signal.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the registry is not opened.</exception>
    /// <exception cref="KeyNotFoundException">Thrown when this node does not serve the group.</exception>
    internal ReplicaApplySignal ApplySignalFor(string id) => OpenedGroups[id].Signal;

    internal ReplicaEligibility ConfigureEligibility(string groupId, ReplicaVotingRecord configuration) => OpenedGroups[groupId].ConfigureEligibility(configuration);

    /// <summary>Gets the participation gate for a served group.</summary>
    /// <param name="id">Replica group identifier.</param>
    /// <returns>The participation gate.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the registry is not opened.</exception>
    /// <exception cref="KeyNotFoundException">Thrown when this node does not serve the group.</exception>
    internal ReplicaEligibility EligibilityFor(string id) => OpenedGroups[id].Eligibility;

    /// <summary>Determines whether a served group retains an outcome, resolved or still in flight, for a client operation.</summary>
    /// <param name="groupId">Replica group identifier.</param>
    /// <param name="cacheName">The cache name, the scope of client operations.</param>
    /// <param name="operationId">The operation identifier.</param>
    /// <returns>
    /// <see langword="true" /> when a commit of the operation would replay or wait for a recorded outcome instead of deciding, and also
    /// while the outcomes of the log are not rebuilt since it was opened: the commit, which rebuilds them first, then decides.
    /// </returns>
    internal bool HasRecordedOutcome(string groupId, string cacheName, string operationId) => TryGetLog(groupId, out var log) &&
                                                                                              (!log.Idempotency.OutcomesRebuilt ||
                                                                                               log.Idempotency.Lookup(cacheName, operationId, [], out _) !=
                                                                                               GroupIdempotencyLookup.Miss);

    internal bool IsLearner(string groupId) => Volatile.Read(ref _groups)?.TryGetValue(groupId, out var group) == true && group.Learner;

    /// <summary>Creates and opens every group log for durable replication.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="omitMetadata">Whether an applied metadata replacement removed this original voter.</param>
    /// <returns>A task that completes when every log is ready.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the registry is already opened.</exception>
    internal async Task OpenAsync(CancellationToken cancellationToken, bool omitMetadata = false)
    {
        using var guard = await _groupChanges.LockAsync(cancellationToken).ConfigureAwait(false);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Interlocked.Exchange(ref _opened, 1) != 0)
            throw new InvalidOperationException("Replica group registry is already opened.");

        var groups = new Dictionary<string, GroupState>(_groupIds.Length, StringComparer.Ordinal);
        try
        {
            foreach (var groupId in _groupIds)
            {
                if (!omitMetadata || !string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal))
                    groups.Add(groupId, await OpenGroupAsync(groupId, cancellationToken).ConfigureAwait(false));
            }
        }
        catch
        {
            foreach (var state in groups.Values)
                await state.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        Volatile.Write(ref _groups, groups.ToFrozenDictionary(StringComparer.Ordinal));
    }

    internal async ValueTask<bool> RetireCatalogGroupAsync(string groupId, Func<string, CancellationToken, Task<bool>> retireLeadership, CancellationToken cancellationToken)
    {
        if (!ExplicitMetadataGenesis || !OpenedGroups.TryGetValue(groupId, out var group))
            return false;

        if (group.StorageClosed)
            return true;

        await group.RetireAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
        if (!await retireLeadership(groupId, cancellationToken).ConfigureAwait(false))
            return false;

        await group.CloseStorageAsync().ConfigureAwait(false);
        return true;
    }

    internal Task RunLocalWorkerAsync<T>(string groupId, T context, Func<T, CancellationToken, Task> work) => OpenedGroups[groupId].RunWorkerAsync(context, work);

    /// <summary>Gets the election state of a served group.</summary>
    /// <param name="id">Replica group identifier.</param>
    /// <returns>The election state.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the registry is not opened.</exception>
    /// <exception cref="KeyNotFoundException">Thrown when this node does not serve the group.</exception>
    internal ReplicaGroupState StateFor(string id) => OpenedGroups[id].Election;

    /// <summary>Gets the hold a state transfer sets on a served group.</summary>
    /// <param name="id">Replica group identifier.</param>
    /// <returns>The transfer hold.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the registry is not opened.</exception>
    /// <exception cref="KeyNotFoundException">Thrown when this node does not serve the group.</exception>
    internal ReplicaTransferHold TransferHoldFor(string id) => OpenedGroups[id].Transfer;

    /// <summary>Gets the follower log for a served group.</summary>
    /// <param name="groupId">Replica group identifier.</param>
    /// <param name="log">The follower log when this node serves the group; otherwise <see langword="null" />.</param>
    /// <returns><see langword="true" /> when this node serves the group; otherwise <see langword="false" />.</returns>
    internal bool TryGetLog(string groupId, [NotNullWhen(true)] out IFollowerLog? log)
    {
        if (Volatile.Read(ref _groups)?.TryGetValue(groupId, out var state) == true && !state.IsRetired)
        {
            log = state.Log;
            return true;
        }

        log = null;
        return false;
    }

    internal bool TryGetPeerLog(string groupId, IReplicaMembership members, [NotNullWhen(true)] out IFollowerLog? log)
    {
        if (!ExplicitMetadataGenesis || (LocalNodeId is { } local && members.IsMember(groupId, local)))
            return TryGetLog(groupId, out log);

        log = null;
        return false;
    }

    /// <summary>Gets the election state of a served group, if the registry is opened and serves it.</summary>
    /// <param name="id">Replica group identifier.</param>
    /// <param name="state">The election state when this node serves the group; otherwise <see langword="null" />.</param>
    /// <returns><see langword="true" /> when this node serves the group.</returns>
    internal bool TryGetState(string id, [NotNullWhen(true)] out ReplicaGroupState? state)
    {
        if (Volatile.Read(ref _groups)?.TryGetValue(id, out var group) == true)
        {
            state = group.Election;
            return true;
        }

        state = null;
        return false;
    }

    [DoesNotReturn]
    private static FrozenDictionary<string, GroupState> ThrowNotOpened() => throw new InvalidOperationException("Replica group registry is not opened.");

    private static void ValidateGroupIds(IReadOnlyList<string> groupIds)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < groupIds.Count; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(groupIds[i]);
            if (!seen.Add(groupIds[i]))
                throw new ArgumentException("Replica group identifiers must be distinct.", nameof(groupIds));
        }
    }

    /// <summary>Creates and opens the log of one group, adopts the configured topology, and builds its participation gate.</summary>
    /// <param name="groupId">Replica group identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="plan">The committed data-group plan for a dynamic replica.</param>
    /// <param name="learner">Whether this copy must wait for a verified state transfer before it has data.</param>
    /// <param name="restoreStartupPreference">Whether the first tenure can transfer to the admitted preferred voter.</param>
    /// <returns>The opened group state; the log is disposed when opening fails.</returns>
    private async Task<GroupState> OpenGroupAsync(
        string groupId,
        CancellationToken cancellationToken,
        CatalogGroupPlan? plan = null,
        bool learner = false,
        bool restoreStartupPreference = false)
    {
        FollowerLog? log = null;
        try
        {
            var composition = plan == null && !learner ? _composition : GroupComposition.Create(groupId);
            log = new FollowerLog(_root, groupId, composition, _loggerFactory.CreateLogger<FollowerLog>(), _options, plan == null ? null : EntryPolicy.RangeCluster, _writers);
            await log.OpenAsync(cancellationToken).ConfigureAwait(false);

            // Refused before the committer applies anything from the log.
            await log.AdoptTopologyAsync(TopologyFingerprint, _generation, cancellationToken).ConfigureAwait(false);
            var metadata = ExplicitMetadataGenesis && string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal);
            if (!learner && (metadata || plan != null))
            {
                var voters = plan?.Voters ?? MetadataGenesisVoters;
                var origin = plan?.PreferredLeader ?? voters[0];
                await ReplicaGroupGenesis.SeedAsync(log, voters, origin, cancellationToken).ConfigureAwait(false);
            }

            await PinRecoveredTailAsync(log, groupId, cancellationToken).ConfigureAwait(false);
            var replicaCount = plan?.Voters.Length ?? _replicaCount;
            var eligibility = new ReplicaEligibility(replicaCount);

            // A complete group with no durable progress starts with every member ready: there is nothing
            // to disagree about, and verified appends keep the quorum honest afterwards. Any
            // durable state means a restart, which stays recovering until a repair session
            // verifies it, and so does a copy that is not complete.
            var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
            if (status is { LastLogIndex: 0, CommitIndex: 0, MemberState: GroupMemberState.Complete } && log.SnapshotPath == null)
            {
                var zero = new ReplicaProgress(1, 0, 0, 0, TopologyFingerprint, _generation);
                for (var r = 0; r < eligibility.ReplicaCount; r++)
                    _ = eligibility.TryMarkReady(r, in zero);
            }

            var election = new ReplicaGroupState(replicaCount, Election, ElectionClock, plan != null || metadata ? PolicyOptions.MaxReplicaCount + 1 : null)
            {
                PreferredInitialLeader = plan?.PreferredLeader ?? FirstCatalogCandidate(metadata, learner),
                RestoreStartupPreference = restoreStartupPreference && !learner,
            };
            var state = new GroupState(log, eligibility, new ReplicaApplySignal(), election, new ReplicaTransferHold(), learner);
            log = null;
            return state;
        }
        finally
        {
            if (log != null)
                await log.DisposeAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Shortens only the first genesis voter's initial deadline, leaving all other voters on their regular timers.</summary>
    /// <param name="metadata">Whether this is the catalog group.</param>
    /// <param name="learner">Whether the local replica is joining as a learner.</param>
    /// <returns>The local identifier for an early campaign, or null for ordinary election timing.</returns>
    private string? FirstCatalogCandidate(bool metadata, bool learner) =>
        metadata && !learner && string.Equals(LocalNodeId, MetadataGenesisVoters[0], StringComparison.Ordinal) ? LocalNodeId : null;

    /// <summary>Pins every decodable entry of the recovered uncommitted tail in the idempotency state of a group log.</summary>
    /// <param name="log">The opened group log.</param>
    /// <param name="groupId">Replica group identifier.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <remarks>
    /// An entry the log holds but has not committed may still commit, so a same-identity retry must wait for its outcome instead of running
    /// again: the pin holds the identity until the apply of the entry resolves it or a truncation releases it. The pins are taken before
    /// the group is published, so no retry can see the group without them. An entry whose record cannot be read, or whose identity is held
    /// with another fingerprint, is logged and left unpinned; its apply refuses an unreadable record anyway.
    /// </remarks>
    private async Task PinRecoveredTailAsync(FollowerLog log, string groupId, CancellationToken cancellationToken)
    {
        var tail = await log.GetUncommittedTailAsync(cancellationToken).ConfigureAwait(false);
        for (var i = 0; i < tail.Count; i++)
        {
            var entry = tail[i];
            if (EntryPolicy.IsDynamic && ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan))
                continue;

            if (RangeMutationCodec.ReadData(in entry) is not { } record || record.LogIndex != entry.LogIndex || record.Term != entry.Term)
            {
                ReplicaGroupRegistryLog.TailPinSkipped(_log, groupId, entry.LogIndex, "its record cannot be read");
                continue;
            }

            var kind = GroupRecordKinds.FromScope(record.OperationScope);
            var reserved = log.Idempotency.Reserve(
                record.OperationScope,
                record.OperationId,
                record.OperationFingerprint.Span,
                kind,
                entry.LogIndex,
                entry.Term,
                new GroupReserveOptions(true, record.OutcomePayload.Length, EntryPolicy.IsDynamic ? record.KeyPayload : default));
            if (reserved != GroupIdempotencyReserveResult.Success)
            {
                ReplicaGroupRegistryLog.TailPinSkipped(
                    _log,
                    groupId,
                    entry.LogIndex,
                    reserved == GroupIdempotencyReserveResult.FingerprintMismatch ? "its identity is held with another fingerprint" : "the idempotency state refused it");
            }
        }
    }

    [ThreadSafe]
    private sealed class GroupState : IAsyncDisposable
    {
        private readonly Lock _configurationGate = new();
        private readonly CancellationTokenSource _retirement = new();
        private readonly Lock _workerGate = new();
        private readonly List<Task> _workers = [];
        private Task? _close;
        private Task? _drain;
        private ReplicaEligibility _eligibility;

        internal GroupState(FollowerLog log, ReplicaEligibility eligibility, ReplicaApplySignal signal, ReplicaGroupState election, ReplicaTransferHold transfer, bool learner)
        {
            Log = log;
            _eligibility = eligibility;
            Signal = signal;
            Election = election;
            Transfer = transfer;
            Learner = learner;
        }

        internal ReplicaGroupState Election { get; }

        internal ReplicaEligibility Eligibility => Volatile.Read(ref _eligibility);

        internal bool IsRetired => _retirement.IsCancellationRequested;

        internal bool Learner { get; }

        internal FollowerLog Log { get; }

        internal ReplicaApplySignal Signal { get; }

        internal bool StorageClosed => Volatile.Read(ref _close)?.IsCompletedSuccessfully == true;

        internal ReplicaTransferHold Transfer { get; }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await CloseStorageAsync().ConfigureAwait(false);
            }
            finally
            {
                _retirement.Dispose();
            }
        }

        internal Task CloseStorageAsync()
        {
            lock (_workerGate)
                return _close ??= Log.DisposeAsync().AsTask();
        }

        internal ReplicaEligibility ConfigureEligibility(ReplicaVotingRecord configuration)
        {
            lock (_configurationGate)
            {
                if (_eligibility.Configuration?.SameConfiguration(configuration) == true)
                    return _eligibility;

                var newEligibility = new ReplicaEligibility(configuration);
                Volatile.Write(ref _eligibility, newEligibility);
                return newEligibility;
            }
        }

        internal Task RetireAsync()
        {
            lock (_workerGate)
                return _drain ??= DrainWorkersAsync();
        }

        internal Task RunWorkerAsync<T>(T context, Func<T, CancellationToken, Task> work)
        {
            lock (_workerGate)
            {
                if (IsRetired)
                    return Task.CompletedTask;

                var worker = work(context, _retirement.Token);
                _workers.Add(worker);
                return worker;
            }
        }

        private async Task DrainWorkersAsync()
        {
            Election.Voting.SuspendAuthority();
            Election.SetElectionDriven(false);
            await _retirement.CancelAsync().ConfigureAwait(false);

            // No later worker is admitted once cancellation was requested.
            await Task.WhenAll(_workers).ConfigureAwait(false);
        }
    }
}
