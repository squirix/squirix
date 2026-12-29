using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>The election state of this node in one replica group: its role, its term, its authority, and the contacts that keep it.</summary>
/// <remarks>
/// The election driver of the group is the only writer of the role, the term, and the authority; the replication RPC paths only post
/// what they saw (a leader contact, a higher term, a follower reply), and a higher term than the driver's wakes it. The term here mirrors
/// the durable term of the group log the driver acted on; the log stays the source of truth. While no driver runs for the group (automatic
/// failover off, or fewer than three replicas) the state stays a follower without authority and only records contacts.
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaGroupState
{
    /// <summary>Marks a follower slot that never answered the current leader.</summary>
    private const long NoContact = long.MinValue;

    private readonly long[] _followerContact;
    private readonly Lock _sync = new();
    private readonly ReplicaApplySignal _wake = new();
    private bool _driven;
    private bool _hasAuthority;
    private ulong _highestObservedTerm;
    private string _knownLeader = string.Empty;
    private ulong _knownLeaderTerm;
    private long _lastElectionReset = NoContact;
    private long _lastLeaderContact = NoContact;
    private long _leaderSince;
    private ReplicaGroupRole _role;
    private ulong _term;
    private (ReplicaVotingRecord? Record, int SelfSlot) _voting;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupState" /> class.</summary>
    /// <param name="replicaCount">The number of replicas of the group, this node included.</param>
    /// <param name="options">The election timing of the group.</param>
    /// <param name="clock">The time source of every contact and timeout; only its monotonic timestamp is read.</param>
    /// <param name="capacity">Optional slot capacity for an expanded Raft member table.</param>
    internal ReplicaGroupState(int replicaCount, ElectionTimerOptions options, TimeProvider clock, int? capacity = null)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(replicaCount, 1);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(clock);
        ReplicaCount = replicaCount;
        var slots = Math.Max(replicaCount, capacity ?? replicaCount);
        _followerContact = new long[slots];
        _followerContact.AsSpan().Fill(NoContact);
        ElectableContacts = new ReplicaElectableContacts(slots, clock);
        Transfers = new TransferState(this);
        Voting = new VotingState(this);
        Options = options;
        Clock = clock;
        TransferProgress = new ReplicaTransferProgress(clock);
    }

    /// <summary>Gets whether the apply loop of the group cannot apply the committed entries it holds; a node in that case does not campaign.</summary>
    internal ReplicaApplyBlock ApplyBlock { get; } = new();

    internal int Capacity => _followerContact.Length;

    /// <summary>Gets the time source of every contact and timeout.</summary>
    internal TimeProvider Clock { get; }

    /// <summary>Gets when the followers last answered as voters and as candidates, which tell whether another leader could be elected.</summary>
    internal ReplicaElectableContacts ElectableContacts { get; }

    /// <summary>Gets a value indicating whether this node is the leader of the group and its leader-term entry is committed.</summary>
    internal bool HasAuthority
    {
        get
        {
            lock (_sync)
                return _hasAuthority;
        }
    }

    /// <summary>Gets the highest term this node saw for the group, from its own log or from any peer.</summary>
    internal ulong HighestObservedTerm
    {
        get
        {
            lock (_sync)
                return _highestObservedTerm;
        }
    }

    /// <summary>Gets a value indicating whether an election driver runs for the group, so its leader term comes from an election.</summary>
    internal bool IsElectionDriven
    {
        get
        {
            lock (_sync)
                return _driven;
        }
    }

    /// <summary>Gets the election timing of the group.</summary>
    internal ElectionTimerOptions Options { get; }

    internal string? PreferredInitialLeader { get; init; }

    /// <summary>Gets the number of replicas of the group, this node included.</summary>
    internal int ReplicaCount { get; }

    internal bool RestoreStartupPreference { get; init; }

    /// <summary>Gets the election role of this node in the group.</summary>
    internal ReplicaGroupRole Role
    {
        get
        {
            lock (_sync)
                return _role;
        }
    }

    /// <summary>Gets the signal published whenever the authority or the known leader of the group may have changed.</summary>
    internal ReplicaRouteSignal RouteChanged { get; } = new();

    /// <summary>Gets the term the driver acts in: the term it follows, campaigns in, or leads.</summary>
    internal ulong Term
    {
        get
        {
            lock (_sync)
                return _term;
        }
    }

    /// <summary>Gets when a state transfer of this leader last made progress, which holds the authority deadline.</summary>
    internal ReplicaTransferProgress TransferProgress { get; }

    internal TransferState Transfers { get; }

    internal VotingState Voting { get; }

    /// <summary>Gets a value indicating whether the last leader contact is recent enough that this node still refuses a pre-vote on its behalf.</summary>
    /// <remarks>Read under <see cref="_sync" />.</remarks>
    private bool HasLiveLeaderContactLocked => _lastLeaderContact != NoContact && Clock.GetElapsedTime(_lastLeaderContact) < Options.ElectionTimeout;

    /// <summary>Starts a vote round in a term the log already holds durably with this node's own vote.</summary>
    /// <param name="term">The candidate term.</param>
    internal void BecomeCandidate(ulong term)
    {
        lock (_sync)
        {
            SetRoleLocked(ReplicaGroupRole.Candidate);
            _term = term;
            _ = RaiseLocked(term);
            RouteChanged.Publish();
        }
    }

    /// <summary>Follows a term; authority is cleared before anything else changes.</summary>
    /// <param name="term">The durable term of the log.</param>
    /// <param name="forgetLeader">Whether the known leader is forgotten, as when the election timeout fired without its contact.</param>
    internal void BecomeFollower(ulong term, bool forgetLeader)
    {
        lock (_sync)
        {
            SetRoleLocked(ReplicaGroupRole.Follower);
            _term = term;
            _ = RaiseLocked(term);
            if (forgetLeader)
            {
                _knownLeader = string.Empty;
                _knownLeaderTerm = 0;
                _lastLeaderContact = NoContact;
            }

            RouteChanged.Publish();
        }
    }

    /// <summary>Leads a won term, without authority until its leader-term entry is committed.</summary>
    /// <param name="term">The won term.</param>
    /// <returns><see langword="false" /> when no driver runs any more, so the group stays a follower.</returns>
    internal bool BecomeLeader(ulong term)
    {
        lock (_sync)
        {
            if (!_driven)
            {
                // No driver runs any more: the role stays as it is, and only the authority is cleared.
                SetRoleLocked(_role);
                return false;
            }

            SetRoleLocked(ReplicaGroupRole.Leader);
            _term = term;
            _ = RaiseLocked(term);
            _leaderSince = Clock.GetTimestamp();
            _followerContact.AsSpan().Fill(NoContact);
            ElectableContacts.Reset();
            _knownLeader = string.Empty;
            _knownLeaderTerm = 0;
            _lastLeaderContact = NoContact;
            RouteChanged.Publish();
            return true;
        }
    }

    /// <summary>Starts a pre-vote round.</summary>
    internal void BecomePreCandidate()
    {
        lock (_sync)
        {
            SetRoleLocked(ReplicaGroupRole.PreCandidate);
            RouteChanged.Publish();
        }
    }

    /// <summary>Gets the monotonic timestamp from which the follower election timeout runs: the last leader contact or granted vote.</summary>
    /// <returns>The timestamp, or <see langword="null" /> when neither happened yet.</returns>
    internal long? ElectionResetTimestamp()
    {
        lock (_sync)
            return _lastElectionReset == NoContact ? null : _lastElectionReset;
    }

    /// <summary>Grants the leader authority once its leader-term entry is committed, unless a higher term was seen meanwhile.</summary>
    /// <param name="term">The term whose leader-term entry is committed.</param>
    /// <returns><see langword="true" /> when this node now has authority in <paramref name="term" />; never once the driver stopped.</returns>
    internal bool GrantAuthority(ulong term)
    {
        lock (_sync)
        {
            if (!_driven || _role != ReplicaGroupRole.Leader || _term != term || _highestObservedTerm > term || _voting.Record?.Voting.Contains(_voting.SelfSlot) == false)
                return false;

            _hasAuthority = true;
            RouteChanged.Publish();
            return true;
        }
    }

    /// <summary>Tells whether this leader heard from enough followers lately to form a majority with itself.</summary>
    /// <param name="leaderReplicaIndex">The slot of this node, which counts for itself.</param>
    /// <param name="window">How recent a follower reply must be.</param>
    /// <returns>
    /// <see langword="true" /> while a majority answered within the window, and for one window after this node became leader, so a new
    /// leader is not deposed before its first heartbeats could be answered.
    /// </returns>
    internal bool HasQuorumContact(int leaderReplicaIndex, TimeSpan window)
    {
        lock (_sync)
        {
            if (Clock.GetElapsedTime(_leaderSince) < window)
                return true;

            if (_voting.Record is { } configured)
                return configured.Voting.HasQuorum(Voting.RecentContacts(configured.Voting.SlotCount, _voting.SelfSlot, window));

            var recent = 1;
            for (var i = 0; i < ReplicaCount; i++)
            {
                if (i != leaderReplicaIndex && _followerContact[i] != NoContact && Clock.GetElapsedTime(_followerContact[i]) < window)
                    recent++;
            }

            return recent * 2 > ReplicaCount;
        }
    }

    /// <summary>Tells whether the group has a live leader as far as this node knows: itself with authority, or a recent contact.</summary>
    /// <param name="window">How recent the leader contact must be.</param>
    /// <returns><see langword="true" /> when a pre-vote must be refused, so a node cut off for a while cannot disrupt a working leader.</returns>
    internal bool HasRecentLeaderContact(TimeSpan window)
    {
        lock (_sync)
            return (_role == ReplicaGroupRole.Leader && _hasAuthority) || (_lastLeaderContact != NoContact && Clock.GetElapsedTime(_lastLeaderContact) < window);
    }

    /// <summary>Records a granted vote, which postpones this node's own election like a leader contact does.</summary>
    internal void ObserveGrantedVote()
    {
        lock (_sync)
            _lastElectionReset = Clock.GetTimestamp();
    }

    /// <summary>Records a term seen anywhere for the group; a term above the driver's wakes the driver, which steps down to it.</summary>
    /// <param name="term">The term seen.</param>
    internal void ObserveHigherTerm(ulong term)
    {
        bool wake;
        lock (_sync)
            wake = RaiseLocked(term);

        if (wake)
            _wake.Notify();
    }

    /// <summary>Reads, in one consistent view, what the replica status reports of this node in the group.</summary>
    /// <returns>
    /// The role; whether this node leads with authority; whether it is in contact with a majority as far as its role can tell (a leader:
    /// a majority answered within the election timeout, the quorum check of the driver; any other role: a leader contacted it within the
    /// election timeout); and the highest term it saw.
    /// </returns>
    internal (ReplicaGroupRole Role, bool HasAuthority, bool HasMajorityContact, ulong ObservedTerm) ObserveStatus()
    {
        lock (_sync)
        {
            // The leader's own slot never records a contact: only its followers answer it. The lock is reentrant.
            var contact = _role == ReplicaGroupRole.Leader ? HasQuorumContact(-1, Options.ElectionTimeout) : HasLiveLeaderContactLocked;
            return (_role, _hasAuthority, contact, _highestObservedTerm);
        }
    }

    /// <summary>Reads, in one consistent view, the authority of this node and the leader it last accepted contact from.</summary>
    /// <returns>
    /// A served view; its known leader is the last accepted contact while this node is a follower and heard that leader within the election
    /// timeout, and <see langword="default" /> in any other role or once the leader went silent, so a candidate, a leader, or a follower
    /// that would grant a pre-vote names no other node. The state does not know this node's identifier, so authority does not
    /// name it either.
    /// </returns>
    internal GroupLeaderView ReadRoute()
    {
        lock (_sync)
        {
            var known = _role == ReplicaGroupRole.Follower && _knownLeader.Length != 0 && HasLiveLeaderContactLocked ? new LeaderRoute(_knownLeader, _knownLeaderTerm) : default;
            return new GroupLeaderView(true, _hasAuthority, _role == ReplicaGroupRole.Leader && !_hasAuthority, _term, _highestObservedTerm, known);
        }
    }

    /// <summary>Records leader contact and samples campaign readiness under the same lock.</summary>
    /// <param name="leaderId">The leader that sent the request.</param>
    /// <param name="term">The durable term after the request.</param>
    /// <returns>Whether the follower can currently campaign.</returns>
    internal bool RecordContactAndCheckCandidacy(string? leaderId, ulong term)
    {
        bool wake;
        bool canCampaign;
        lock (_sync)
        {
            // A newer term may have arrived while this append was waiting for disk.
            if (term < _highestObservedTerm)
                return false;

            wake = RaiseLocked(term);
            if (_role != ReplicaGroupRole.Leader || term > _term)
            {
                // A contact from a leader that went silent makes its route visible again, so the waiters for a leader are woken.
                var revived = _knownLeader.Length != 0 && !HasLiveLeaderContactLocked;
                var now = Clock.GetTimestamp();
                _lastLeaderContact = now;
                _lastElectionReset = now;
                if (FollowLeaderLocked(leaderId, term) || revived)
                    RouteChanged.Publish();
            }

            canCampaign = _driven && _role == ReplicaGroupRole.Follower && _highestObservedTerm == term && ApplyBlock.Denial() == FailoverDenial.None;
        }

        if (wake)
            _wake.Notify();

        return canCampaign;
    }

    /// <summary>Records the reply of a follower to an append or heartbeat of this leader.</summary>
    /// <param name="replicaIndex">The slot of the follower.</param>
    /// <param name="replyTerm">The durable term of the follower; above the leader term it is a higher term, never a contact.</param>
    /// <param name="expectedLeaderTerm">The term that started an asynchronous probe, when its reply must count only for that term.</param>
    /// <param name="configuration">The voting entry from the pipeline that sent the request, if any.</param>
    /// <param name="canStand">Whether a replying voter can stand for election, or null when the reply proves only contact.</param>
    /// <param name="transferProgress">Whether this contact also advances a state transfer.</param>
    /// <returns><see langword="true" /> when the reply was recorded as a contact: this node leads and the reply is not of a higher term.</returns>
    internal bool RecordFollowerContact(
        int replicaIndex,
        ulong replyTerm,
        ulong? expectedLeaderTerm = null,
        ReplicaVotingRecord? configuration = null,
        bool? canStand = null,
        bool transferProgress = false)
    {
        bool wake;
        var recorded = false;
        lock (_sync)
        {
            wake = RaiseLocked(replyTerm);
            if (!wake && _role == ReplicaGroupRole.Leader && replyTerm <= _term && (expectedLeaderTerm == null || expectedLeaderTerm == _term) && replicaIndex >= 0 &&
                replicaIndex < _followerContact.Length && (_voting.Record == null || (configuration?.Voting.Contains(replicaIndex) == true &&
                                                                                      (ReferenceEquals(configuration, _voting.Record) ||
                                                                                       _voting.Record.SameConfiguration(configuration)))))
            {
                _followerContact[replicaIndex] = Clock.GetTimestamp();
                if (canStand is { } ready)
                    ElectableContacts.Record(replicaIndex, ready);
                if (transferProgress)
                    TransferProgress.Record();

                recorded = true;
            }
        }

        if (wake)
            _wake.Notify();

        return recorded;
    }

    /// <summary>Restarts the quorum grace of a leader still without authority, after a promotion attempt that held its driver.</summary>
    /// <param name="term">The led term.</param>
    /// <remarks>
    /// A promotion that starts the leadership probes the followers before any heartbeat, and it holds that probe until a majority
    /// answered from their logs or every follower answered or timed out; the grace then restarts when the heartbeats can, so the leader is
    /// not deposed for followers it could not ask. A leader without authority serves nothing, so the longer tenure admits nothing; a
    /// leader already authorized keeps its grace.
    /// </remarks>
    internal void RestartQuorumGrace(ulong term)
    {
        lock (_sync)
        {
            if (_role == ReplicaGroupRole.Leader && _term == term && !_hasAuthority)
                _leaderSince = Clock.GetTimestamp();
        }
    }

    /// <summary>Marks whether an election driver runs for the group.</summary>
    /// <param name="driven">Whether the driver runs.</param>
    /// <remarks>A driver that stops leaves the group a follower without authority.</remarks>
    internal void SetElectionDriven(bool driven)
    {
        lock (_sync)
        {
            _driven = driven;
            if (driven)
                return;

            SetRoleLocked(ReplicaGroupRole.Follower);
            RouteChanged.Publish();
        }
    }

    /// <summary>Waits until a higher term wakes the driver or <paramref name="delay" /> elapses.</summary>
    /// <param name="delay">The longest wait.</param>
    /// <param name="cancellationToken">Cancellation token; its cancellation ends the wait with <see cref="TimedWaitResult.Canceled" />.</param>
    /// <returns>
    /// <see cref="TimedWaitResult.Signaled" /> when a wake-up was pending, <see cref="TimedWaitResult.TimedOut" /> when the delay elapsed,
    /// <see cref="TimedWaitResult.Canceled" /> on cancellation.
    /// </returns>
    internal Task<TimedWaitResult> WaitAsync(TimeSpan delay, CancellationToken cancellationToken) => _wake.WaitAsync(delay, Clock, cancellationToken);

    /// <summary>Follows the leader a contact names, or forgets the known one when the contact carries a newer term without a name.</summary>
    /// <param name="leaderId">The leader the contact names, or <see langword="null" /> when it names none.</param>
    /// <param name="term">The term of the contact.</param>
    /// <returns><see langword="true" /> when the known leader changed.</returns>
    /// <remarks>Called under <see cref="_sync" />.</remarks>
    private bool FollowLeaderLocked(string? leaderId, ulong term)
    {
        if (string.IsNullOrEmpty(leaderId))
        {
            // A newer term without a named leader deposes the known one, so its route does not look fresh.
            if (term <= _knownLeaderTerm || _knownLeader.Length == 0)
                return false;

            _knownLeader = string.Empty;
            _knownLeaderTerm = term;
            return true;
        }

        if (term < _knownLeaderTerm || (term == _knownLeaderTerm && string.Equals(leaderId, _knownLeader, StringComparison.Ordinal)))
            return false;

        _knownLeader = leaderId;
        _knownLeaderTerm = term;
        return true;
    }

    /// <summary>Raises the highest observed term; a leader loses its authority at once to a term above its own.</summary>
    /// <param name="term">The term seen.</param>
    /// <returns><see langword="true" /> when the term is above the driver's term while a driver runs, so the driver must be woken.</returns>
    /// <remarks>
    /// The driver still steps down and retires; the authority is gone before it even wakes, so no write is admitted meanwhile. A revoked
    /// authority, and a higher term seen by a leader still waiting for its authority, are published as a route change: a call waiting for
    /// that authority ends at once.
    /// </remarks>
    private bool RaiseLocked(ulong term)
    {
        if (term > _highestObservedTerm)
            _highestObservedTerm = term;

        if (term <= _term || _role != ReplicaGroupRole.Leader)
            return _driven && term > _term;

        _hasAuthority = false;
        RouteChanged.Publish();
        return _driven && term > _term;
    }

    /// <summary>Moves this node to a role without authority; authority comes only with <see cref="GrantAuthority" />.</summary>
    /// <param name="role">The new role.</param>
    /// <remarks>Called under <see cref="_sync" />.</remarks>
    private void SetRoleLocked(ReplicaGroupRole role)
    {
        _hasAuthority = false;
        _role = role;
    }

    internal sealed class TransferState
    {
        private readonly ReplicaGroupState _state;
        private ulong _acceptedTransferTerm;
        private ulong _fencedOfferTerm;
        private RangeVoluntaryTransfer? _offer;
        private (string Source, ReplicaVotingRecord? Voting, RangeVoluntaryTransfer? Request)? _pendingTransfer;

        internal TransferState(ReplicaGroupState state)
        {
            _state = state;
        }

        internal bool AcceptTransfer(string source, ulong term, ReplicaVotingRecord? voting = null, RangeVoluntaryTransfer? request = null)
        {
            lock (_state._sync)
            {
                // The follower checked the durable term. The election driver may still be processing the preceding term.
                if (!KnowsSourceLocked(source, term) || _acceptedTransferTerm >= term || _state.ApplyBlock.Denial() != FailoverDenial.None)
                    return false;

                _acceptedTransferTerm = term;
                _pendingTransfer = (source, voting, request);
            }

            _state._wake.Notify();
            return true;
        }

        internal void CloseOffers(ulong term)
        {
            lock (_state._sync)
            {
                // Discard a retry that raced the drain. A slow target that never passed the fence can still retry.
                _fencedOfferTerm = Math.Max(_fencedOfferTerm, term);
                Volatile.Write(ref _offer, null);
            }
        }

        internal bool RefusesPreVote(string? source, ulong durableTerm, ulong proposedTerm)
        {
            lock (_state._sync)
            {
                var live = _state._hasAuthority || _state.HasLiveLeaderContactLocked;
                var scoped = source != null && durableTerm < ulong.MaxValue && proposedTerm == durableTerm + 1 && FollowsSourceLocked(source, durableTerm);
                return _state._driven && live && !scoped;
            }
        }

        internal ulong StopForTransfer()
        {
            lock (_state._sync)
            {
                var term = _state._hasAuthority && _state._highestObservedTerm == _state._term ? _state._term : 0UL;
                _state.SetElectionDriven(false);
                return term;
            }
        }

        internal RangeVoluntaryTransfer? TakeOffer() => Volatile.Read(ref _offer) == null ? null : Interlocked.Exchange(ref _offer, null);

        internal string? TakeTransfer(ulong durableTerm, ReplicaVotingRecord? voting = null) => TakeTransfer(durableTerm, voting, out _);

        internal string? TakeTransfer(ulong durableTerm, ReplicaVotingRecord? voting, out RangeVoluntaryTransfer? request)
        {
            request = null;
            lock (_state._sync)
            {
                // A step that read the log before the append must leave the newer hint for the next step.
                if (durableTerm < _acceptedTransferTerm || _state._term < _acceptedTransferTerm)
                    return null;

                var (source, acceptedVoting, acceptedRequest) = _pendingTransfer.GetValueOrDefault();
                _pendingTransfer = null;
                request = acceptedRequest;
                var valid = source != null && _acceptedTransferTerm == durableTerm && FollowsSourceLocked(source, durableTerm) &&
                            ReplicaVotingRecord.Matches(voting, acceptedVoting);
                return valid ? source : null;
            }
        }

        internal bool TryOffer(RangeVoluntaryTransfer request)
        {
            lock (_state._sync)
            {
                if (!_state._driven || !_state._hasAuthority || _state._role != ReplicaGroupRole.Leader || _state._term != request.Term ||
                    _state._highestObservedTerm != request.Term || _state.ApplyBlock.IsBlocked || _state.ReplicaCount < 3 || _fencedOfferTerm >= request.Term)
                    return false;

                if (Volatile.Read(ref _offer) is { } queued && queued.Term == request.Term)
                    return queued.IntentId == request.IntentId;

                Volatile.Write(ref _offer, request);
            }

            _state._wake.Notify();
            return true;
        }

        private bool FollowsSourceLocked(string source, ulong term) => _state._term == term && KnowsSourceLocked(source, term);

        private bool KnowsSourceLocked(string source, ulong term) => _state.ReplicaCount is >= 3 and <= TopologyConstraints.MaxReplicaCount &&
                                                                     _state is { _driven: true, _role: ReplicaGroupRole.Follower } && term is > 0 and < ulong.MaxValue &&
                                                                     _state._term <= term && _state._highestObservedTerm == term && _state._knownLeaderTerm == term &&
                                                                     source.Length > 0 && string.Equals(_state._knownLeader, source, StringComparison.Ordinal);
    }

    internal sealed class VotingState
    {
        private readonly ReplicaGroupState _owner;
        private ulong _yieldTerm;

        internal VotingState(ReplicaGroupState owner)
        {
            _owner = owner;
        }

        internal bool HasElectableQuorum(int leaderSlot, TimeSpan window)
        {
            lock (_owner._sync)
            {
                return _owner._voting.Record is { } configuration
                    ? _owner.ElectableContacts.HasQuorum(_owner._voting.SelfSlot, window, configuration.Voting)
                    : _owner.ElectableContacts.HasMajority(leaderSlot, window, _owner.ReplicaCount);
            }
        }

        internal (GroupLeaderView Route, bool Quorum) Observe(ReplicaVotingRecord record)
        {
            lock (_owner._sync)
            {
                // Only leaders install the contact table. Followers use the committed log configuration for hints.
                if (_owner._role == ReplicaGroupRole.Leader && _owner._voting.Record?.SameConfiguration(record) != true)
                    return default;

                // Election grace protects a new leader from stepping down. Only actual contacts count as observation evidence.
                var route = _owner.ReadRoute();
                var quorum = _owner._role == ReplicaGroupRole.Leader && route.HasAuthority && record.Voting.HasQuorum(
                    RecentContacts(record.Voting.SlotCount, _owner._voting.SelfSlot, _owner.Options.ElectionTimeout));
                return (route, quorum);
            }
        }

        internal bool MustYield(ulong term)
        {
            lock (_owner._sync)
                return _yieldTerm == term;
        }

        internal ulong RecentContacts(int slotCount, int selfSlot, TimeSpan window)
        {
            var recent = selfSlot >= 0 ? 1UL << selfSlot : 0;
            for (var i = 0; i < slotCount; i++)
            {
                if (i != selfSlot && _owner._followerContact[i] != NoContact && _owner.Clock.GetElapsedTime(_owner._followerContact[i]) < window)
                    recent |= 1UL << i;
            }

            return recent;
        }

        internal void SuspendAuthority()
        {
            lock (_owner._sync)
            {
                _owner._hasAuthority = false;
                _owner._leaderSince = _owner.Clock.GetTimestamp();
                _owner.RouteChanged.Publish();
            }
        }

        /// <summary>Renews a live follower timer only while the matching append is still active.</summary>
        /// <param name="log">The local follower log.</param>
        /// <param name="leaderId">Authenticated leader.</param>
        /// <param name="term">Term of the incoming probe.</param>
        /// <param name="voting">Voter configuration of the incoming probe.</param>
        /// <returns>A higher observed term, the renewed term, or zero on refusal.</returns>
        internal ulong RenewContact(FollowerLog log, string leaderId, ulong term, ReplicaVotingRecord voting)
        {
            lock (_owner._sync)
            {
                if (_owner._highestObservedTerm > term)
                    return _owner._highestObservedTerm;

                if (!_owner._driven || _owner._role != ReplicaGroupRole.Follower || _owner._knownLeaderTerm != term ||
                    !string.Equals(_owner._knownLeader, leaderId, StringComparison.Ordinal) || _owner._lastLeaderContact == NoContact)
                    return 0;

                var now = _owner.Clock.GetTimestamp();
                if (_owner.Clock.GetElapsedTime(_owner._lastLeaderContact, now) >= _owner.Options.ElectionTimeout)
                    return 0;

                // Election state first, then the short append identity lock. Neither waits for journal I/O.
                using var guard = log.InspectActiveAppend(out var append);
                if (append.Term != term || !string.Equals(append.Leader, leaderId, StringComparison.Ordinal) || !ReplicaVotingRecord.Matches(voting, append.Voting))
                    return 0;

                _owner._lastLeaderContact = now;
                _owner._lastElectionReset = now;
                return term;
            }
        }

        internal void UpdateVoting(ReplicaVotingRecord configuration, int selfSlot)
        {
            if (configuration.Members.Length > _owner.Capacity)
                throw new ArgumentOutOfRangeException(nameof(configuration), "The voting table exceeds the reserved group slots.");

            lock (_owner._sync)
            {
                if (_owner._voting.Record?.SameConfiguration(configuration) == true && selfSlot == _owner._voting.SelfSlot)
                    return;

                _owner._voting = (configuration, selfSlot);
                _owner._hasAuthority = false;
                _owner._leaderSince = _owner.Clock.GetTimestamp();
                _owner._followerContact.AsSpan().Fill(NoContact);
                _owner.ElectableContacts.Reset();
                _owner.RouteChanged.Publish();
            }
        }

        internal void YieldLeadership(ulong term)
        {
            lock (_owner._sync)
            {
                if (_owner._term != term || _owner._role != ReplicaGroupRole.Leader)
                    return;

                _yieldTerm = term;
                _owner._hasAuthority = false;
                _owner.RouteChanged.Publish();
            }

            _owner._wake.Notify();
        }
    }
}
