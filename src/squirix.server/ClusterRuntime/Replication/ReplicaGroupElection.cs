using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>The election driver of one replica group on this node: it campaigns when the leader goes silent, leads a won term, and steps down.</summary>
/// <remarks>
///     <para>
///     One caller runs <see cref="StepAsync" /> at a time, after <see cref="NextDelay" /> or when the group state wakes it; the driver is
///     the only writer of the role, term, and authority of the group state, and every round it starts ends inside the step, with its
///     unanswered calls canceled and awaited, so no late reply is ever counted. Terms are made durable in the group log before the driver
///     acts on them: a pre-vote changes nothing, a candidate persists its term and its own vote through the same vote path a peer's request
///     takes, and a higher term seen anywhere is persisted before the driver follows it.
///     </para>
///     <para>
///     A follower campaigns once no leader contact or granted vote happened for the election timeout plus a seeded jitter: a pre-vote round
///     first, then the vote round in the next term. A won term goes to the leadership, which commits a leader-term entry; authority is
///     granted only once that entry is committed by a majority. A leader heartbeats its followers, retries the promotion until it is
///     authorized, and steps down on a higher term or once a majority stayed silent for an election timeout, revoking its authority before
///     it retires. A leader that stays without authority past its deadline steps down the same way and, once its retirement completes,
///     does not campaign for a little longer than the longest normal timer, so another member can take the group; see
///     <see cref="AuthorityDeadline" />. A leader with authority that applies no committed entry for the apply timeout, as with a full node
///     journal, does the same: it reads the apply progress from the leadership on every tick, without the commit gate that a blocked apply
///     holds, and it reports the timeout and revokes its authority before the retirement, which waits for that gate, starts in a later step.
///     A leader with authority whose appends to its own group log keep failing or hang does the same after the append timeout, but only while
///     the followers without it form a majority that answered lately: with no such majority nobody could take the group, so the leader keeps
///     it and serves its reads. It reads the append progress from the leadership without any gate, as it does the apply progress.
///     A static leader, which no election hands the group to, has no such deadline, and nobody else can take its group.
///     A follower whose own apply of the group is blocked (see <see cref="ReplicaApplyBlock" />) does not campaign: it would win only to fail
///     its start applying the committed backlog. It still votes and accepts appends, and campaigns again once its apply recovers.
///     </para>
///     <para>
///     The provisional term one of the group this node owns needs no election: only the owner may lead it, so a complete log that never
///     left it and has no committed history is led at term one at once; a recovered committed owner waits for a new election. A copy that
///     is not complete neither leads nor campaigns nor votes. The leadership reports a
///     failure to promote or retire as <see langword="false" />; anything it throws faults the step.
///     </para>
/// </remarks>
internal sealed class ReplicaGroupElection
{
    private readonly AuthorityDeadline _deadline;
    private readonly ReplicaRpcHeader _header;
    private readonly ElectionJitter _jitter;
    private readonly IReplicaLeadership _leadership;
    private readonly IFollowerLog _log;
    private readonly string[] _members;
    private readonly ReplicaVoteRound _round;
    private readonly int _selfSlot;
    private readonly ReplicaGroupState _state;
    private readonly IReplicaVoteGateway _votes;
    private long _armedAt;
    private bool _preferStartupLeader;
    private bool _retirePending;
    private bool _started;
    private (TimeSpan Regular, TimeSpan? Startup) _timeouts;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupElection" /> class.</summary>
    /// <param name="state">The election state of the group.</param>
    /// <param name="log">The group log, which holds the term and the vote durably.</param>
    /// <param name="votes">The vote RPCs to the other members.</param>
    /// <param name="leadership">The leader side the driver hands a won term to.</param>
    /// <param name="members">The members of the group in slot order, this node among them.</param>
    /// <param name="header">The envelope of the vote RPCs: group, topology, and this node as sender; its term is replaced per round.</param>
    /// <exception cref="ArgumentException">This node is not a member of the group, or the state counts another number of replicas.</exception>
    internal ReplicaGroupElection(ReplicaGroupState state, IFollowerLog log, IReplicaVoteGateway votes, IReplicaLeadership leadership, string[] members, in ReplicaRpcHeader header)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(votes);
        ArgumentNullException.ThrowIfNull(leadership);
        ArgumentNullException.ThrowIfNull(members);
        ArgumentException.ThrowIfNullOrWhiteSpace(header.GroupId);
        ArgumentException.ThrowIfNullOrWhiteSpace(header.SenderNodeId);
        if (members.Length < state.ReplicaCount || members.Length > state.Capacity)
            throw new ArgumentException("The members do not match the replica count of the group state.", nameof(members));

        _selfSlot = Array.IndexOf(members, header.SenderNodeId);
        if (_selfSlot < 0)
            throw new ArgumentException($"Node '{header.SenderNodeId}' is not a member of replica group '{header.GroupId}'.", nameof(members));

        _state = state;
        _log = log;
        _leadership = leadership;
        _members = [.. members];
        _votes = votes;
        _round = new ReplicaVoteRound(votes, _members, _selfSlot, state);
        _header = header with { Term = 0, LeaderNodeId = string.Empty };
        _jitter = new ElectionJitter(state.Options.JitterSeed, header.GroupId);
        _deadline = new AuthorityDeadline(state.Clock, state.Options);
        Arm();
    }

    /// <summary>Why the leader of a term leaves it.</summary>
    internal enum LeaderExit
    {
        /// <summary>It stays.</summary>
        None = 0,

        /// <summary>A higher term was observed.</summary>
        HigherTerm = 1,

        /// <summary>It got no authority within its deadline.</summary>
        AuthorityTimedOut = 2,

        /// <summary>It has authority but applied no committed entry within the apply deadline.</summary>
        ApplyTimedOut = 3,

        /// <summary>It has authority but its appends to its own group log failed within the append deadline, and the followers can elect another leader.</summary>
        AppendTimedOut = 4,

        /// <summary>The leader lost contact with a majority.</summary>
        QuorumContactLost = 5,

        /// <summary>Voting requested that the leader yield.</summary>
        YieldRequested = 6,

        /// <summary>The leader fenced its term for a targeted transfer.</summary>
        TargetedTransfer = 7,
    }

    /// <summary>Gets the replica group identifier.</summary>
    internal string GroupId => _header.GroupId;

    /// <summary>Gets the decision that started retirement, including while retirement is pending.</summary>
    internal LeaderExit LastExit { get; private set; }

    /// <summary>Gets how long the caller waits before the next step unless the group state wakes it first.</summary>
    /// <returns>The heartbeat interval while leading, retiring, or not started; otherwise the time left until this node may campaign.</returns>
    internal TimeSpan NextDelay() => _retirePending || _state.Role == ReplicaGroupRole.Leader || !_started ? _state.Options.HeartbeatInterval : TimeLeft();

    /// <summary>Runs one step of the driver.</summary>
    /// <param name="cancellationToken">Cancellation token; its cancellation ends the step by throwing.</param>
    /// <returns>What the step did.</returns>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken" /> was canceled.</exception>
    internal async Task<ElectionOutcome> StepAsync(CancellationToken cancellationToken)
    {
        if (!_started)
            return await StartAsync(cancellationToken).ConfigureAwait(false);
        if (_state.Role == ReplicaGroupRole.Leader)
            return await LeadStepAsync(cancellationToken).ConfigureAwait(false);
        if (_retirePending)
            return await RetireAsync(_state.Term, cancellationToken).ConfigureAwait(false);

        // The log may have adopted a newer term on a follower path (an append or a vote of another node): the state follows it, so
        // later contacts in that term are not mistaken for a higher term that wakes the driver.
        var status = await _log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (status.CurrentTerm > _state.Term)
            _state.BecomeFollower(status.CurrentTerm, false);

        return true switch
        {
            _ when _state.HighestObservedTerm > status.CurrentTerm => await FollowAsync(_state.HighestObservedTerm, cancellationToken).ConfigureAwait(false),
            _ when _state.Transfers.TakeTransfer(status.CurrentTerm, status.VotingConfiguration, out var request) is { } source && request?.Authorized != false =>
                await CampaignAsync(status, cancellationToken, source, request?.IntentId ?? Guid.Empty).ConfigureAwait(false) with { TransferSourceTerm = status.CurrentTerm },
            _ when TimeLeft() > TimeSpan.Zero => new ElectionOutcome(ElectionEvent.None, status.CurrentTerm),
            _ => await CampaignAsync(status, cancellationToken).ConfigureAwait(false),
        };
    }

    /// <summary>Stops driving the group: it stays a follower without authority, and votes for the own group are refused again.</summary>
    internal void Stop() => _state.SetElectionDriven(false);

    /// <summary>Restarts the election timeout with a fresh jitter.</summary>
    private void Arm()
    {
        _armedAt = _state.Clock.GetTimestamp();
        _timeouts = (_state.Options.ElectionTimeout + _jitter.Next(_state.Options.MaxJitter), null);
    }

    /// <summary>Campaigns for the next term once the election timeout fired: a pre-vote round, then the vote round.</summary>
    /// <param name="status">The log status read at the start of the step.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="source">The retired leader for this campaign, when triggered by a transfer.</param>
    /// <param name="intent">The transfer identifier, or an empty identifier for a regular election.</param>
    /// <returns>The outcome of the campaign.</returns>
    private async Task<ElectionOutcome> CampaignAsync(FollowerLogStatus status, CancellationToken cancellationToken, string? source = null, Guid intent = default)
    {
        if (!EffectiveMembership.CanCampaignIn(in status, _header.SenderNodeId))
            return Lose(ElectionEvent.PreVoteLost, status.CurrentTerm);

        _state.BecomeFollower(status.CurrentTerm, true);
        var verdict = FailoverActivationGate.CheckElection(
            _members.Length,
            true,
            true,
            status.MemberState == GroupMemberState.Complete,
            status.Readiness == FollowerLogReadiness.Ready,
            status.CurrentTerm,
            _state.HighestObservedTerm);

        // A node whose apply is blocked could win, but its start would then fail applying the committed backlog and cost the group a term
        // and an election for nothing. The same holds before the apply loop looked at the group, which it does after local recovery: the
        // node waits for that decision. It still votes and accepts appends; only its own candidacy waits. The flag is read without any
        // gate. With every member blocked nobody campaigns, which is no worse than a blocked winner that fails its start.
        var apply = _state.ApplyBlock.Denial();
        if (verdict.Eligible && apply != FailoverDenial.None)
            verdict = new FailoverEligibilityVerdict(false, apply);

        if (!verdict.Eligible)
        {
            Arm();

            // The apply loop decides soon after local recovery: a node waiting for it checks again after a heartbeat interval, not a
            // full election timeout, so it campaigns soon after the decision. The wait is never zero, so the driver does not spin.
            if (verdict.Denial == FailoverDenial.ApplyUnassessed)
                _timeouts.Regular = _state.Options.HeartbeatInterval;

            return new ElectionOutcome(ElectionEvent.Denied, status.CurrentTerm, verdict.Denial);
        }

        // The pre-vote changes no term anywhere: a node that cannot win, or that a live leader still serves, gives up here. Term one
        // belongs to the owner of the group alone, so the first election is for term two.
        var term = Math.Max(status.CurrentTerm + 1, 2UL);
        _state.BecomePreCandidate();
        var (highest, hasQuorum) = await EffectiveMembership.RunAsync(
            this,
            true,
            _header with { Term = term, TransferSource = source, TransferIntent = intent },
            status,
            cancellationToken).ConfigureAwait(false);
        return true switch
        {
            _ when highest > status.CurrentTerm => await FollowAsync(highest, cancellationToken).ConfigureAwait(false),
            _ when hasQuorum => await VoteAsync(term, cancellationToken).ConfigureAwait(false),
            _ => Lose(ElectionEvent.PreVoteLost, status.CurrentTerm),
        };
    }

    /// <summary>Makes a higher term durable and follows it, re-arming the election with a fresh jitter.</summary>
    /// <param name="term">The higher term.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The outcome: the term followed, or the term that could not be made durable.</returns>
    /// <remarks>
    /// Re-arming keeps a follower of a new term from campaigning at once, and a log that cannot make the term durable from being retried
    /// in a busy loop: the next attempt waits for the election timeout.
    /// </remarks>
    private async Task<ElectionOutcome> FollowAsync(ulong term, CancellationToken cancellationToken)
    {
        var durable = await PersistTermAsync(term, cancellationToken).ConfigureAwait(false);
        _state.BecomeFollower(durable == 0 ? _state.Term : durable, false);
        Arm();
        return durable == 0 ? new ElectionOutcome(ElectionEvent.TermNotDurable, term) : new ElectionOutcome(ElectionEvent.TermObserved, durable);
    }

    /// <summary>Leads a won term: the leadership commits its leader-term entry, and authority follows once it is committed.</summary>
    /// <param name="term">The won term.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="firstTenure">Whether the vote used the founding record with no preceding leader entry.</param>
    /// <returns><see cref="ElectionEvent.Authorized" /> when the entry is already committed; otherwise <see cref="ElectionEvent.Elected" />.</returns>
    private async Task<ElectionOutcome> LeadAsync(ulong term, CancellationToken cancellationToken, bool firstTenure = false)
    {
        // A driver stopped meanwhile leaves the group a follower: nothing is promoted.
        if (!_state.BecomeLeader(term))
            return new ElectionOutcome(ElectionEvent.None, term);

        _preferStartupLeader = firstTenure;
        _deadline.Begin();
        return await PromoteAsync(term, cancellationToken).ConfigureAwait(false)
            ? new ElectionOutcome(ElectionEvent.Authorized, term)
            : new ElectionOutcome(ElectionEvent.Elected, term);
    }

    /// <summary>One leader tick: leave on a higher term, a silent majority, or a missed authority, apply, or append deadline, else heartbeat and promote.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The outcome of the tick.</returns>
    private async Task<ElectionOutcome> LeadStepAsync(CancellationToken cancellationToken)
    {
        var term = _state.Term;
        if (_state.Voting.MustYield(term))
        {
            LastExit = LeaderExit.YieldRequested;
            return await StepDownAsync(term, true, cancellationToken).ConfigureAwait(false);
        }

        var exit = LeaderVerdict(term);
        if (exit != LeaderExit.None)
            return await LeaveAsync(term, exit, cancellationToken).ConfigureAwait(false);

        var offer = _state.Transfers.TakeOffer();
        var leader = offer != null || _preferStartupLeader;
        if (leader && _state.HasAuthority && await TargetedTransfer.RunIfReadyAsync(this, term, offer, cancellationToken).ConfigureAwait(false) is { } transfer)
            return transfer;

        await _leadership.HeartbeatAsync(GroupId, cancellationToken).ConfigureAwait(false);
        return true switch
        {
            _ when _state.HasAuthority => new ElectionOutcome(ElectionEvent.None, term),
            _ when await PromoteAsync(term, cancellationToken).ConfigureAwait(false) => new ElectionOutcome(ElectionEvent.Authorized, term),
            _ => new ElectionOutcome(ElectionEvent.PromotionPending, term),
        };
    }

    /// <summary>Decides whether the leader of a term must leave it.</summary>
    /// <param name="term">The term led.</param>
    /// <returns>
    /// <see cref="LeaderExit.HigherTerm" /> or <see cref="LeaderExit.QuorumContactLost" /> on loss of leadership, otherwise <see cref="LeaderExit.AuthorityTimedOut" />
    /// when the leader got no authority within its deadline; otherwise <see cref="LeaderExit.ApplyTimedOut" /> when the leader with authority
    /// applied no committed entry within its apply deadline, or otherwise <see cref="LeaderExit.AppendTimedOut" /> when the leader with authority
    /// failed to append to its own log within its append deadline while the followers form a majority; both checked after the first;
    /// otherwise <see cref="LeaderExit.None" />.
    /// </returns>
    /// <remarks>The apply and append progress are read only by a leader with authority that no higher term or silent majority deposes.</remarks>
    private LeaderExit LeaderVerdict(ulong term)
    {
        if (_state.HighestObservedTerm > term)
            return LeaderExit.HigherTerm;
        if (!_state.HasQuorumContact(_selfSlot, _state.Options.ElectionTimeout))
            return LeaderExit.QuorumContactLost;

        // The apply and append windows are judged only in the tick that observed the progress: a higher term seen meanwhile revokes the
        // authority, and the next tick then deposes the leader instead of timing it out.
        if (!_state.HasAuthority)
            return _deadline.IsOverdue(_state.TransferProgress.IsRecent(_state.Options.ElectionTimeout)) ? LeaderExit.AuthorityTimedOut : LeaderExit.None;

        _deadline.ObserveApply(_leadership.ApplyProgress(GroupId));
        _deadline.ObserveAppend(_leadership.AppendProgress(GroupId));

        return true switch
        {
            _ when _deadline.IsOverdue(_state.TransferProgress.IsRecent(_state.Options.ElectionTimeout)) => LeaderExit.AuthorityTimedOut,
            _ when _deadline.IsApplyOverdue() => LeaderExit.ApplyTimedOut,
            _ when _deadline.IsAppendOverdue() && _state.Voting.HasElectableQuorum(_selfSlot, _state.Options.ElectionTimeout) => LeaderExit.AppendTimedOut,
            _ => LeaderExit.None,
        };
    }

    /// <summary>Leaves the led term; a leader that missed its authority, apply, or append deadline then does not campaign for a while.</summary>
    /// <param name="term">The term led.</param>
    /// <param name="exit">Why the leader leaves.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>
    /// The outcome of the step-down; for a missed deadline it also carries how long the leader waited, and a missed apply or append deadline
    /// reports <see cref="ElectionEvent.ApplyTimedOut" /> or <see cref="ElectionEvent.AppendTimedOut" />.
    /// </returns>
    /// <remarks>
    /// The authority is revoked before the retirement, as for every step-down. A missed apply or append deadline returns at once, with the
    /// retirement left to the next step: the retirement waits for the commit gate, which a hung apply or append may hold, and the report
    /// must not wait for it.
    /// The retirement stays pending while a committed entry is unapplied and keeps the node from campaigning until it completes; the group
    /// has no heartbeat meanwhile, so another member takes it.
    /// </remarks>
    private async Task<ElectionOutcome> LeaveAsync(ulong term, LeaderExit exit, CancellationToken cancellationToken)
    {
        LastExit = exit;
        if (exit is not (LeaderExit.AuthorityTimedOut or LeaderExit.ApplyTimedOut or LeaderExit.AppendTimedOut))
            return await StepDownAsync(term, true, cancellationToken).ConfigureAwait(false);

        // The abstain starts when the retirement inside the step-down completes, possibly in a later step.
        if (exit is LeaderExit.ApplyTimedOut or LeaderExit.AppendTimedOut)
        {
            var stalled = exit == LeaderExit.ApplyTimedOut ? _deadline.GiveUpApply() : _deadline.GiveUpAppend();
            _ = await StepDownAsync(term, false, cancellationToken).ConfigureAwait(false);
            return new ElectionOutcome(exit == LeaderExit.ApplyTimedOut ? ElectionEvent.ApplyTimedOut : ElectionEvent.AppendTimedOut, term, FailoverDenial.None, stalled);
        }

        var waited = _deadline.GiveUp();
        _ = await StepDownAsync(term, true, cancellationToken).ConfigureAwait(false);
        return new ElectionOutcome(ElectionEvent.SteppedDown, term, FailoverDenial.None, waited);
    }

    private ElectionOutcome Lose(ElectionEvent lost, ulong term, FailoverDenial denial = FailoverDenial.None)
    {
        _state.BecomeFollower(term, false);
        Arm();
        return new ElectionOutcome(lost, term, denial);
    }

    /// <summary>Makes a term durable in the group log.</summary>
    /// <param name="term">The term.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The durable term, at least <paramref name="term" />; zero when the log could not make it durable.</returns>
    /// <remarks>A log that is not ready reports its old term instead of adopting a higher one, which counts as a failure here.</remarks>
    private async Task<ulong> PersistTermAsync(ulong term, CancellationToken cancellationToken)
    {
        try
        {
            var durable = await _log.ObserveTermAsync(term, cancellationToken).ConfigureAwait(false);
            return durable >= term ? durable : 0UL;
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            // The log failed its readiness with the write: nothing acts on the term, and the step is retried.
            return 0UL;
        }
    }

    /// <summary>Promotes the led term once and grants authority when its leader-term entry is committed.</summary>
    /// <param name="term">The led term.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when this node now has authority in <paramref name="term" />.</returns>
    /// <remarks>
    /// A promotion that held the driver for a heartbeat interval or more, such as a start whose probes waited for followers that gave no
    /// answer from their logs, sent no heartbeat meanwhile: without authority, the quorum check then restarts its grace, so the leader is
    /// not deposed for followers it could not ask. A quick promotion that stays pending restarts nothing, so a leader no majority answers
    /// still steps down.
    /// </remarks>
    private async Task<bool> PromoteAsync(ulong term, CancellationToken cancellationToken)
    {
        var started = _state.Clock.GetTimestamp();
        if (await _leadership.PromoteAsync(GroupId, term, cancellationToken).ConfigureAwait(false) && _state.GrantAuthority(term))
        {
            _deadline.Granted();
            return true;
        }

        _deadline.AttemptFailed();
        if (_state.Clock.GetElapsedTime(started) >= _state.Options.HeartbeatInterval)
            _state.RestartQuorumGrace(term);

        return false;
    }

    private async Task<ElectionOutcome> RetireAsync(ulong term, CancellationToken cancellationToken)
    {
        var retired = await _leadership.RetireAsync(GroupId, cancellationToken).ConfigureAwait(false);
        _retirePending = !retired;
        _deadline.RetireAnswered(retired);
        return new ElectionOutcome(retired ? ElectionEvent.SteppedDown : ElectionEvent.RetirePending, term);
    }

    /// <summary>Starts driving the group: an uncommitted own group may bootstrap at the provisional term; every other group is followed.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The outcome of the start.</returns>
    private async Task<ElectionOutcome> StartAsync(CancellationToken cancellationToken)
    {
        // Driven first, so a vote that raises the own group's term from here on is answered by the log and seen below.
        _state.SetElectionDriven(true);
        var status = await _log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        var own = string.Equals(GroupId, _header.SenderNodeId, StringComparison.Ordinal);

        // The own group decides its provisional term only from a ready, complete log; until then the start is retried, not skipped.
        if (own && ElectionHold.OnStart(in status) is { } held)
            return held;

        // An authorized term-one leader may have replicated entries it lost before local fsync. Reusing its term after restart
        // could put a different entry at the same index and term. A committed leader-term entry precedes every admitted user write.
        if (!own || status.CurrentTerm > 1 || status.CommitIndex > 0)
        {
            _started = true;
            _state.BecomeFollower(status.CurrentTerm, false);
            Arm();
            if (status is { CurrentTerm: 1, LastLogIndex: 1, VotingConfiguration: { Index: 1, Term: 1 } } && _state.PreferredInitialLeader is { } preferred)
            {
                // A new catalog group gives its preferred voter a head start. Each later election uses the ordinary timers.
                _timeouts.Startup = string.Equals(preferred, _header.SenderNodeId, StringComparison.Ordinal)
                    ? _state.Options.HeartbeatInterval
                    : _timeouts.Regular + _state.Options.ElectionTimeout;
            }

            return new ElectionOutcome(ElectionEvent.None, status.CurrentTerm);
        }

        // Leading the group starts by applying its committed backlog, so the owner waits for the apply loop to decide, and keeps out of it
        // while the apply is blocked; the start is retried, and the other members elect meanwhile.
        if (_state.ApplyBlock.Denial() is var apply and not FailoverDenial.None)
            return new ElectionOutcome(ElectionEvent.Denied, status.CurrentTerm, apply);

        // Term one belongs to the owner alone: no vote is ever granted for it, so leading it needs none. A log that moved past it
        // meanwhile reports the higher term, and the group is then followed like any other.
        var durable = await PersistTermAsync(1UL, cancellationToken).ConfigureAwait(false);
        if (durable == 0)
            return new ElectionOutcome(ElectionEvent.TermNotDurable, 1UL);

        _started = true;
        if (durable == 1)
            return await LeadAsync(1UL, cancellationToken).ConfigureAwait(false);

        _state.BecomeFollower(durable, false);
        Arm();
        return new ElectionOutcome(ElectionEvent.TermObserved, durable);
    }

    /// <summary>Steps down from a term: authority is revoked first, a higher term is made durable, then the group is retired.</summary>
    /// <param name="term">The term led.</param>
    /// <param name="retireNow">Whether to retire the group in this step; otherwise the next step does, as it waits for the commit gate.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The outcome of the step-down; <see cref="ElectionEvent.RetirePending" /> when the retirement is left to the next step.</returns>
    private async Task<ElectionOutcome> StepDownAsync(ulong term, bool retireNow, CancellationToken cancellationToken)
    {
        _state.BecomeFollower(term, false);
        _retirePending = true;
        Arm();
        var observed = _state.HighestObservedTerm;
        if (observed > term && await PersistTermAsync(observed, cancellationToken).ConfigureAwait(false) is var durable and > 0UL)
            _state.BecomeFollower(durable, false);

        return retireNow ? await RetireAsync(_state.Term, cancellationToken).ConfigureAwait(false) : new ElectionOutcome(ElectionEvent.RetirePending, _state.Term);
    }

    /// <summary>Gets the time until this node may campaign: the later of the election timeout and the end of the abstain after a given-up leadership.</summary>
    /// <returns>The time left; zero once this node may campaign.</returns>
    private TimeSpan TimeLeft()
    {
        // A vote or leader contact ends the initial preference, even on the same clock tick as Arm.
        // Explicit transfers are consumed before this timer is checked.
        var reset = _state.ElectionResetTimestamp();
        var timeout = reset == null && _timeouts.Startup is { } startup ? startup : _timeouts.Regular;
        var timer = timeout - _state.Clock.GetElapsedTime(reset > _armedAt ? reset.Value : _armedAt);
        var abstain = _deadline.AbstainLeft();
        return timer > abstain ? timer : abstain;
    }

    /// <summary>Runs the vote round in a term the pre-vote round found winnable.</summary>
    /// <param name="term">The candidate term.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The outcome of the round.</returns>
    private async Task<ElectionOutcome> VoteAsync(ulong term, CancellationToken cancellationToken)
    {
        // The log may have moved during the pre-vote: the ballot carries its last entry now, and a term reached meanwhile ends the round.
        var current = await _log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (current.BlocksVote(term) || !EffectiveMembership.CanCampaignIn(in current, _header.SenderNodeId))
            return Lose(ElectionEvent.VoteLost, current.CurrentTerm);

        // The apply may have been blocked while the pre-vote ran: no term is made durable for a candidacy that could not lead.
        if (_state.ApplyBlock.IsBlocked)
            return Lose(ElectionEvent.Denied, current.CurrentTerm, FailoverDenial.ApplyBlocked);

        // The own vote takes the path a peer's request takes: the term and the vote are durable before they count.
        FollowerLogVoteResult self;
        try
        {
            var ballot = new ElectionVoteRequest(_header.SenderNodeId, term, current.LastLogIndex, current.LastLogTerm) { EffectiveVoting = current.VotingConfiguration };
            self = await _log.RequestVoteAsync(ballot, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            return Lose(ElectionEvent.TermNotDurable, current.CurrentTerm);
        }

        if (!await ElectionHold.SelfVoteStandsAsync(_log, self, term, cancellationToken).ConfigureAwait(false))
        {
            _state.ObserveHigherTerm(self.CurrentTerm);
            return Lose(ElectionEvent.VoteLost, Math.Max(current.CurrentTerm, self.CurrentTerm));
        }

        _state.BecomeCandidate(term);
        var (highest, hasQuorum) = await EffectiveMembership.RunAsync(this, false, _header with { Term = term }, current, cancellationToken).ConfigureAwait(false);
        return true switch
        {
            _ when highest > term => await FollowAsync(highest, cancellationToken).ConfigureAwait(false),

            // A higher term posted while the round ran (a vote or an append from another node) wins over the grants counted here.
            _ when _state.HighestObservedTerm > term => await FollowAsync(_state.HighestObservedTerm, cancellationToken).ConfigureAwait(false),

            // The own vote is durable by now, so the term stays; a node that cannot apply what it won does not promote.
            _ when hasQuorum && _state.ApplyBlock.IsBlocked => Lose(ElectionEvent.Denied, term, FailoverDenial.ApplyBlocked),
            _ when hasQuorum => await LeadAsync(term, cancellationToken, TargetedTransfer.CanOffer(this, in current)).ConfigureAwait(false),
            _ => Lose(ElectionEvent.VoteLost, term),
        };
    }

    internal static class GracefulStop
    {
        internal static async Task StopAndTransferAsync(ReplicaGroupElection election)
        {
            var term = election._state.Transfers.StopForTransfer();
            if (term == 0 || election._members.Length is < 3 or > TopologyConstraints.MaxReplicaCount)
                return;

            // Reserve one RPC for the hint. A commit already in the gate can take longer than a vote RPC.
            var options = election._state.Options;
            var drain = options.ElectionTimeout - options.VoteRpcTimeout;
            using var fence = new CancellationTokenSource(drain > options.VoteRpcTimeout ? drain : options.VoteRpcTimeout, election._state.Clock);
            try
            {
                if (!await election._leadership.FenceTransferAsync(election.GroupId, term, fence.Token).ConfigureAwait(false))
                    return;

                // Both the voting configuration and the freshest eligible follower can change during the drain.
                var status = await election._log.GetStatusAsync(fence.Token).ConfigureAwait(false);
                var voting = status.VotingConfiguration;
                var target = SelectSuccessor(election, voting);
                if (target == null || status.CurrentTerm != term || election._state.HighestObservedTerm != term || fence.IsCancellationRequested)
                    return;

                using var rpc = new CancellationTokenSource(options.VoteRpcTimeout, election._state.Clock);
                var hint = election._header with { Term = term, LeaderNodeId = election._header.SenderNodeId, EffectiveVoting = voting };
                await election._votes.SendTransferAsync(target, hint, rpc.Token).ConfigureAwait(false);
            }
            catch (Exception exception) when (exception is OperationCanceledException or ServerCallException or IOException or HttpRequestException or TimeoutException
                                                  or InvalidOperationException)
            {
                // The retired source never names another successor. Ordinary election timers remain armed.
            }
        }

        private static bool CanTransferTo(ReplicaGroupElection election, ReplicaVotingRecord? voting, string member, int slot) =>
            !string.Equals(member, election._header.SenderNodeId, StringComparison.Ordinal) && voting?.CanVoteInNewConfiguration(member) != false &&
            election._state.ElectableContacts.CanStand(slot, election._state.Options.ElectionTimeout);

        private static string? SelectSuccessor(ReplicaGroupElection election, ReplicaVotingRecord? voting)
        {
            var members = voting == null ? election._members.AsSpan() : voting.Members.AsSpan();
            string? target = null;
            ulong freshest = 0;
            for (var slot = 0; slot < members.Length; slot++)
            {
                var member = members[slot];
                if (!CanTransferTo(election, voting, member, slot))
                    continue;

                if (election._leadership.MatchIndex(election.GroupId, slot) is not { } matched || (target != null && matched <= freshest))
                    continue;
                target = member;
                freshest = matched;
            }

            return target;
        }
    }

    private static class EffectiveMembership
    {
        internal static bool CanCampaignIn(in FollowerLogStatus status, string candidate) => status.VotingConfiguration is not { } config ||
                                                                                             (config.IsJoint && config.Index > status.CommitIndex
                                                                                                 ? config.CanVote(candidate)
                                                                                                 : config.CanVoteInNewConfiguration(candidate));

        internal static async Task<(ulong Highest, bool HasQuorum)> RunAsync(
            ReplicaGroupElection election,
            bool preVote,
            ReplicaRpcHeader header,
            FollowerLogStatus status,
            CancellationToken cancellationToken)
        {
            var configuration = status.VotingConfiguration;
            var round = configuration == null ? election._round : CreateRound(election, configuration);
            var ownTerm = preVote ? status.CurrentTerm : header.Term;
            var ballot = header with { EffectiveVoting = configuration };
            var last = (status.LastLogIndex, status.LastLogTerm);
            var state = election._state;
            var started = state.Clock.GetTimestamp();
            var (_, highest, hasQuorum) = await round.RunAsync(preVote, ballot, ownTerm, last, cancellationToken).ConfigureAwait(false);

            // A voter may have persisted the vote after its reply deadline. Ask once more in the same
            // term before campaigning in a new one. Count only the new round, never combined answers.
            if (!preVote && !hasQuorum && highest == 0 && state.HighestObservedTerm <= ownTerm &&
                state.Clock.GetElapsedTime(started) >= state.Options.VoteRpcTimeout)
                (_, highest, hasQuorum) = await round.RunAsync(false, ballot, ownTerm, last, cancellationToken).ConfigureAwait(false);

            if (!hasQuorum || configuration == null)
                return (highest, hasQuorum);

            // A configuration can change while replies are in flight. Its successor must start another round.
            var after = await election._log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
            return (Math.Max(highest, after.CurrentTerm), after.VotingConfiguration?.SameConfiguration(configuration) == true);
        }

        private static ReplicaVoteRound CreateRound(ReplicaGroupElection election, ReplicaVotingRecord configuration)
        {
            string[] members = [.. configuration.Members];
            var self = Array.IndexOf(members, election._header.SenderNodeId);
            return new ReplicaVoteRound(election._votes, members, self, election._state, configuration.Voting);
        }
    }

    private static class TargetedTransfer
    {
        internal static bool CanOffer(ReplicaGroupElection election, in FollowerLogStatus status) =>
            election._state is { RestoreStartupPreference: true, ReplicaCount: >= 3 and <= TopologyConstraints.MaxReplicaCount, PreferredInitialLeader: { } preferred } &&
            !string.Equals(preferred, election._header.SenderNodeId, StringComparison.Ordinal) &&
            status is { LastLogIndex: 1, LastLogTerm: 1, VotingConfiguration: { Index: 1, Term: 1, IsJoint: false } voting } && voting.CanVote(preferred);

        internal static async Task<ElectionOutcome?> RunIfReadyAsync(ReplicaGroupElection election, ulong term, RangeVoluntaryTransfer? offer, CancellationToken token)
        {
            if (!IsEligible(election, term, offer, out var preferred, out var startupSlot))
                return null;

            using var timeout = new CancellationTokenSource(election._state.Options.VoteRpcTimeout, election._state.Clock);
            using var budget = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, token);
            try
            {
                var status = await election._log.GetStatusAsync(budget.Token).ConfigureAwait(false);
                var voting = status.VotingConfiguration;
                if (status.CurrentTerm != term || voting is not { IsJoint: false } || !MatchesVoting(voting, offer, preferred, startupSlot))
                {
                    if (offer == null)
                        election._preferStartupLeader = false;
                    return null;
                }

                var slot = voting.Members.IndexOf(preferred);
                if (!CanTransfer(election, in status, voting, preferred, slot, offer))
                    return null;

                if (!await election._leadership.FenceTransferAsync(election.GroupId, term, budget.Token, (voting, slot), offer).ConfigureAwait(false))
                    return null;

                if (offer != null)
                    election._state.Transfers.CloseOffers(term);
                election._preferStartupLeader = false;
                election.LastExit = LeaderExit.TargetedTransfer;
                var outcome = await election.StepDownAsync(term, true, budget.Token).ConfigureAwait(false);
                if (outcome.Event == ElectionEvent.SteppedDown && election._state.HighestObservedTerm == term && offer?.Authorized != false)
                {
                    var hint = election._header with
                    {
                        Term = term,
                        LeaderNodeId = election._header.SenderNodeId,
                        EffectiveVoting = voting,
                        TransferIntent = offer?.IntentId ?? Guid.Empty,
                    };
                    await election._votes.SendTransferAsync(preferred, hint, budget.Token).ConfigureAwait(false);
                }

                return outcome;
            }
            catch (Exception exception) when (IsTransferFailure(exception, token))
            {
                // A failed hint leaves the retired tenure fenced. Ordinary election timers continue on every voter.
                if (election._state.Role == ReplicaGroupRole.Leader)
                    return null;

                var result = election._retirePending ? ElectionEvent.RetirePending : ElectionEvent.SteppedDown;
                return new ElectionOutcome(result, term);
            }
        }

        private static bool CanTransfer(
            ReplicaGroupElection election,
            in FollowerLogStatus status,
            ReplicaVotingRecord voting,
            string preferred,
            int slot,
            RangeVoluntaryTransfer? offer) => slot >= 0 && voting.CanVote(preferred) && voting.CanVote(election._header.SenderNodeId) &&
                                              election._state.ElectableContacts.CanStand(slot, election._state.Options.ElectionTimeout) && (offer == null ||
                                                  (status.CommitIndex >= voting.Index && election._leadership.MatchIndex(election.GroupId, slot) is { } matched &&
                                                   matched >= status.LastLogIndex));

        private static bool IsEligible(ReplicaGroupElection election, ulong term, RangeVoluntaryTransfer? offer, out string preferred, out int startupSlot)
        {
            startupSlot = -1;
            preferred = string.Empty;
            if (offer != null && (!string.Equals(offer.GroupId, election.GroupId, StringComparison.Ordinal) ||
                                  !string.Equals(offer.Source, election._header.SenderNodeId, StringComparison.Ordinal) || offer.Term != term || !offer.Authorized))
                return false;

            preferred = offer?.Target ?? election._state.PreferredInitialLeader!;
            if (offer != null)
                return true;

            startupSlot = Array.IndexOf(election._members, preferred);
            return startupSlot >= 0 && election._state.ElectableContacts.CanStand(startupSlot, election._state.Options.ElectionTimeout);
        }

        private static bool IsTransferFailure(Exception exception, CancellationToken token) => (exception is OperationCanceledException && !token.IsCancellationRequested) ||
                                                                                               exception is ServerCallException or IOException or HttpRequestException
                                                                                                   or TimeoutException;

        private static bool MatchesVoting(ReplicaVotingRecord voting, RangeVoluntaryTransfer? offer, string preferred, int startupSlot) =>
            offer == null ? voting is { Index: 1, Term: 1 } && voting.Members.IndexOf(preferred) == startupSlot : voting.Index == offer.Configuration;
    }
}
