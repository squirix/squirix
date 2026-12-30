using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Probes the followers of a replica group this node leads for verification, without the commit gate.</summary>
/// <remarks>
/// Followers are probed without the gate, so a dead or slow peer never delays writes. A quick probing ends once a majority answered, and
/// the verification that follows a quick pass that admitted nobody waits for every follower. The verdicts are admitted afterwards under the
/// commit gate of the committer, and the followers that answered but lack entries are handed to the catch-up pass.
/// </remarks>
internal sealed class ReplicaVerificationProbe
{
    /// <summary>Gets the longest wait for one follower to answer a verification probe.</summary>
    internal static readonly TimeSpan ProbeTimeout = TimeSpan.FromSeconds(1);

    private readonly IReplicaRpcGateway _gateway;

    private readonly ulong _generation;
    private readonly string _groupId;
    private readonly IServerLogger _log;
    private readonly ReplicaGroupRegistry _registry;
    private readonly Lock _reportSync = new();
    private readonly ReadOnlyMemory<byte> _topologyFingerprint;
    private CatchUpOffer? _catchUp;

    /// <summary>The blocked tail last reported, so the warning is logged once per blocked state, not on every verification pass.</summary>
    private BlockedTail? _reportedBlockedTail;

    /// <summary>The followers the last admitted verification found answering, and the pipeline lookup of their catch-up target.</summary>
    private MemberTable _table;

    /// <summary>Initializes a new instance of the <see cref="ReplicaVerificationProbe" /> class.</summary>
    /// <param name="registry">Replica group registry of this node.</param>
    /// <param name="locator">Replica group locator resolving the owned group members.</param>
    /// <param name="gateway">Follower replication RPCs.</param>
    /// <param name="identity">The replica group identifier and this node identifier, the leader of the group and a member of it.</param>
    /// <param name="topologyFingerprint">Replica identity fingerprint.</param>
    /// <param name="generation">Static configuration generation.</param>
    /// <param name="log">Logger for the blocked tail report.</param>
    /// <exception cref="InvalidOperationException">This node is not a member of the group.</exception>
    internal ReplicaVerificationProbe(
        ReplicaGroupRegistry registry,
        IReplicaGroupLocator locator,
        IReplicaRpcGateway gateway,
        (string GroupId, string SelfId) identity,
        ReadOnlyMemory<byte> topologyFingerprint,
        ulong generation,
        IServerLogger log)
    {
        _registry = registry;
        var members = locator.GetReplicaMembers(identity.GroupId);
        _gateway = gateway;
        _groupId = identity.GroupId;
        SelfId = identity.SelfId;
        _topologyFingerprint = topologyFingerprint;
        _generation = generation;
        _log = log;
        Repairs = new ReplicaRepairQueue(registry.EntryPolicy.IsDynamic ? PolicyOptions.MaxReplicaCount + 1 : members.Length);
        _table = new MemberTable(members, Array.IndexOf(members, SelfId), null);
        if (_table.SelfSlot < 0 && !registry.EntryPolicy.IsDynamic)
            throw new InvalidOperationException($"Node '{SelfId}' is not a member of replica group '{_groupId}'.");
    }

    /// <summary>Gets the slot of this node in the group, the slot it leads from; every other slot is a follower.</summary>
    internal int LeaderReplicaIndex => Volatile.Read(ref _table).SelfSlot;

    /// <summary>Gets the follower slots the commit path demoted, waiting for the readiness service to verify and catch them up.</summary>
    internal ReplicaRepairQueue Repairs { get; }

    /// <summary>Gets the identifier of this node, which leads the group from <see cref="LeaderReplicaIndex" />.</summary>
    internal string SelfId { get; }

    /// <summary>Re-probes the verified slots when the leader tail moved, admits the verdicts into the eligibility, and applies them to the coordinator.</summary>
    /// <param name="log">The owned group log.</param>
    /// <param name="snapshot">The follower probing taken outside the commit gate.</param>
    /// <param name="coordinator">The running coordinator the verified slots are admitted into.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The eligibility of the group after the verdicts were applied.</returns>
    /// <remarks>Runs under the commit gate of the committer.</remarks>
    internal async Task<ReplicaEligibility> AdmitVerifiedSlotsAsync(
        IFollowerLog log,
        ReplicaVerificationSnapshot snapshot,
        ReplicaCommitCoordinator coordinator,
        CancellationToken cancellationToken)
    {
        var status = snapshot.Status;
        var probed = snapshot.Probed;
        var current = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);

        // A commit may have moved the tail between the unguarded probe and the gate: the verdicts then describe
        // an older tail, so the slots that answered are probed again against the current one.
        if (current.LastLogIndex != status.LastLogIndex || current.LastLogTerm != status.LastLogTerm)
            probed = await ProbeFollowersAsync(snapshot.Answered, snapshot.Members, snapshot.Header, in current, int.MaxValue, cancellationToken).ConfigureAwait(false);

        // StartAsync may have verified some of these slots while this call waited for the gate: an older verdict
        // must not demote them.
        var eligibility = _registry.EligibilityFor(_groupId);
        for (var i = 0; i < probed.Length; i++)
        {
            if (eligibility.CanCountInWriteQuorum(i))
                probed[i] = default;
        }

        ReplicaReadinessProbe.ApplyAll(eligibility, LeaderReplicaIndex, probed, in current, _topologyFingerprint, _generation, coordinator);
        return eligibility;
    }

    /// <summary>Builds the group members and the replication envelope identity for a term.</summary>
    /// <param name="term">The leader's current term.</param>
    /// <returns>The members in slot order, this node at <see cref="LeaderReplicaIndex" />, and the envelope header naming this node as leader and sender.</returns>
    internal (string[] Members, ReplicaRpcHeader Header) BuildMembership(ulong term)
    {
        var table = Volatile.Read(ref _table);
        return (table.Members, HeaderFor(table, term));
    }

    internal void ConfigureVoting(ReplicaVotingRecord configuration)
    {
        if (Volatile.Read(ref _table).Configuration?.SameConfiguration(configuration) == true)
            return;

        string[] members = [.. configuration.Members];
        var self = Array.IndexOf(members, SelfId);
        if (!configuration.Voting.Contains(self))
            throw new InvalidOperationException("A member outside the effective voting configuration cannot lead.");

        Volatile.Write(ref _table, new MemberTable(members, self, configuration));
        _ = Interlocked.Exchange(ref _catchUp, null);
    }

    /// <summary>Records the followers an admitted verification found answering, for the next catch-up pass.</summary>
    /// <param name="answered">Per-slot flags of the followers that answered their probe.</param>
    /// <param name="targetFor">Resolves the catch-up target of a slot in the pipeline the verification ran against.</param>
    /// <remarks>Runs under the commit gate of the committer, after the verdicts were applied.</remarks>
    internal void OfferCatchUp(bool[] answered, Func<int, ReplicaCatchUpTarget> targetFor) => Volatile.Write(ref _catchUp, new CatchUpOffer(answered, targetFor));

    /// <summary>Probes the non-ready followers against the leader log.</summary>
    /// <param name="log">The group log.</param>
    /// <param name="leaderTerm">The term this node leads the group in when it won it by election; zero when it leads its own group statically, in term one.</param>
    /// <param name="untilMajority">
    /// Whether the probing may end once enough followers accepted the probe or reported a log mismatch to form a majority with the slots that
    /// count, giving up the probes of the followers still silent; an incomplete follower does not count. Otherwise it awaits every probe.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The final verification state, or the probing the admission under the commit gate continues from.</returns>
    /// <remarks>
    /// A log whose term moved past the elected leader term, or past term one for a static leader, is blocked: a newer leader exists, and
    /// this one verifies nothing for it. So is a log that is not ready and a copy that is not complete.
    /// </remarks>
    internal async Task<ReplicaVerificationSnapshot> ProbeAsync(IFollowerLog log, ulong leaderTerm, bool untilMajority, CancellationToken cancellationToken)
    {
        var eligibility = _registry.EligibilityFor(_groupId);
        var (status, canCommit) = await log.GetCommitReadinessAsync(leaderTerm == 0UL ? 1UL : leaderTerm, cancellationToken).ConfigureAwait(false);
        var table = Volatile.Read(ref _table);

        // A replacement may reuse a slot without changing the table width. Publication can overlap a probe.
        if (!table.Matches(status.VotingConfiguration, eligibility))
            return new ReplicaVerificationSnapshot(ReplicaVerification.Pending);

        if (BlockedVerdict(in status, leaderTerm) is { } blocked)
            return new ReplicaVerificationSnapshot(blocked);

        if (!TryResolveTerm(in status, leaderTerm, out var term))
            return new ReplicaVerificationSnapshot(ReplicaVerification.Blocked);

        if (!canCommit)
        {
            // Counting replicas must not commit it, and no current-term entry exists yet to commit it transitively. The state is
            // reported when it starts or changes; the readiness report keeps showing it as blocked on every pass.
            if (ReportBlockedTail(new BlockedTail(status.LastLogIndex, term, false)))
                ReplicaCommitLog.ReplicaTailOfOlderTerm(_log, status.LastLogIndex, term);

            return new ReplicaVerificationSnapshot(ReplicaVerification.Blocked);
        }

        _ = ReportBlockedTail(null);

        if (status.LastLogIndex == status.CommitIndex && eligibility.AllCanCountInWriteQuorum())
            return new ReplicaVerificationSnapshot(ReplicaVerification.AllReady);

        var members = table.Members;
        var header = HeaderFor(table, term);
        var answersNeeded = untilMajority ? eligibility.AnswersForMajority(LeaderReplicaIndex) : int.MaxValue;
        var probed = await ProbeFollowersAsync(
            ReplicaReadinessProbe.NonReadyFollowers(eligibility, LeaderReplicaIndex),
            members,
            in header,
            in status,
            answersNeeded,
            cancellationToken).ConfigureAwait(false);
        var answered = new bool[probed.Length];
        var anyAnswered = false;
        var slots = new ReplicaSlots(LeaderReplicaIndex);
        for (var i = 0; i < probed.Length; i++)
        {
            answered[i] = slots.IsFollower(i) && probed[i].Answered;
            anyAnswered |= answered[i];
        }

        return !anyAnswered && !eligibility.AllCanCountInWriteQuorum()
            ? new ReplicaVerificationSnapshot(ReplicaVerification.Pending)
            : new ReplicaVerificationSnapshot(in status, probed, answered, members, in header);
    }

    /// <summary>Takes the followers to catch up: those the last admitted verification found answering that are still catching up.</summary>
    /// <returns>The catch-up targets in slot order; empty when no verification was admitted since the last call.</returns>
    /// <remarks>Each admitted verification feeds one catch-up pass, so a follower is caught up again only after it answered a new probe.</remarks>
    internal List<ReplicaCatchUpTarget> TakeCatchUpTargets()
    {
        var targets = new List<ReplicaCatchUpTarget>();
        if (Interlocked.Exchange(ref _catchUp, null) is not { } offer)
            return targets;

        var eligibility = _registry.EligibilityFor(_groupId);
        for (var i = 0; i < offer.Answered.Length; i++)
        {
            if (offer.Answered[i] && eligibility.StateFor(i) == ReplicaParticipantState.CatchingUp)
                targets.Add(offer.TargetFor(i));
        }

        return targets;
    }

    /// <summary>Tells whether the state of the leader log blocks the verification and why.</summary>
    /// <param name="status">Durable log status of the group.</param>
    /// <param name="leaderTerm">The elected leader term, or zero for a static leader.</param>
    /// <returns>
    /// <see cref="ReplicaVerification.Unseeded" /> for an open log whose copy awaits the first start, <see cref="ReplicaVerification.Blocked" /> for any other block, otherwise
    /// <see langword="null" />.
    /// </returns>
    private static ReplicaVerification? BlockedVerdict(in FollowerLogStatus status, ulong leaderTerm)
    {
        var unseeded = status is { Readiness: FollowerLogReadiness.Ready, MemberState: GroupMemberState.Unseeded };
        return (unseeded, BlocksVerification(in status, leaderTerm)) switch
        {
            (true, _) => ReplicaVerification.Unseeded,
            (false, true) => ReplicaVerification.Blocked,
            (false, false) => null,
        };
    }

    private static bool BlocksVerification(in FollowerLogStatus status, ulong leaderTerm) => status.Readiness != FollowerLogReadiness.Ready ||
                                                                                             status.MemberState != GroupMemberState.Complete ||
                                                                                             (leaderTerm != 0 && status.CurrentTerm > leaderTerm);

    private ReplicaRpcHeader HeaderFor(MemberTable table, ulong term) =>
        new(_groupId, _topologyFingerprint, _generation, term, SelfId, SelfId) { EffectiveVotingBytes = table.EffectiveVotingBytes };

    private Task<ReplicaProbeResult[]> ProbeFollowersAsync(
        bool[] candidates,
        string[] members,
        in ReplicaRpcHeader header,
        in FollowerLogStatus leader,
        int answersNeeded,
        CancellationToken cancellationToken) => ReplicaReadinessProbe.ProbeAllAsync(
        _gateway,
        (candidates, members),
        header,
        leader,
        new ReplicaProbeBudget(ProbeTimeout, answersNeeded),
        _registry.StateFor(_groupId),
        cancellationToken);

    private bool ReportBlockedTail(BlockedTail? blocked)
    {
        lock (_reportSync)
        {
            var changed = _reportedBlockedTail != blocked;
            _reportedBlockedTail = blocked;
            return changed;
        }
    }

    /// <summary>Resolves the term this node verifies the group in, and reports a static leader whose log moved past term one.</summary>
    /// <param name="status">Durable log status of the group.</param>
    /// <param name="leaderTerm">The elected leader term, or zero for a static leader.</param>
    /// <param name="term">The term to verify in; zero when the group is blocked.</param>
    /// <returns><see langword="false" /> when a static leader's log moved past term one.</returns>
    /// <remarks>A static leader leads term one only: a log an election raised past it has another leader, and this node verifies nothing for it.</remarks>
    private bool TryResolveTerm(in FollowerLogStatus status, ulong leaderTerm, out ulong term)
    {
        term = leaderTerm;
        if (term != 0 || StaticLeaderTerm.TryResolve(in status, out term))
            return true;

        if (ReportBlockedTail(new BlockedTail(0, status.CurrentTerm, true)))
            ReplicaMaintenanceLog.ReplicaStaticLeaderTermAboveOne(_log, _groupId, status.CurrentTerm);

        return false;
    }

    /// <summary>A leader tail that cannot be committed yet: it holds no entry of the current term, or a static leader's log moved past term one.</summary>
    /// <param name="LastIndex">The last index of the tail; zero for a static leader's log past term one, which is reported once per term.</param>
    /// <param name="Term">The leader's current term, or the log term a static leader cannot lead.</param>
    /// <param name="AboveStaticTerm">Whether a static leader's log moved past term one.</param>
    [Immutable]
    private sealed record BlockedTail(ulong LastIndex, ulong Term, bool AboveStaticTerm);

    /// <summary>The followers an admitted verification found answering, with the target lookup of the pipeline it ran against.</summary>
    /// <param name="Answered">Per-slot flags of the followers that answered their probe.</param>
    /// <param name="TargetFor">Resolves the catch-up target of a slot.</param>
    [Immutable]
    private sealed record CatchUpOffer(bool[] Answered, Func<int, ReplicaCatchUpTarget> TargetFor);

    private sealed record MemberTable(string[] Members, int SelfSlot, ReplicaVotingRecord? Configuration)
    {
        internal ReadOnlyMemory<byte> EffectiveVotingBytes { get; } = Configuration == null ? null : ReplicaVotingRecordCodec.Encode(Configuration);

        internal bool Matches(ReplicaVotingRecord? voting, ReplicaEligibility eligibility) =>
            Members.Length == eligibility.ReplicaCount && ReplicaVotingRecord.Matches(Configuration, voting) &&
            ReplicaVotingRecord.Matches(Configuration, eligibility.Configuration);
    }
}
