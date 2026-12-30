using System;
using System.Collections.Generic;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reads replica-group status from the registry without mutating replication state.</summary>
/// <remarks>
/// While automatic failover elects a group of three or more replicas, its election state decides: this node is the leader only with
/// authority, its majority contact is the quorum check of a leader or the recent leader contact of a follower, and the observed term is
/// the highest term it saw.
/// Otherwise (automatic failover off, or fewer than three replicas) majority contact is derived from verified ready participants: fresh
/// groups start fully ready while restarted groups stay recovering until a repair session verifies them; the owning node evaluates
/// leader authority for its own group, and other groups are observed as a follower.
/// </remarks>
[Immutable]
internal sealed class ReplicaGroupStatusSource : IReplicaStatusSource
{
    private readonly Func<string, ReplicaCommitCoordinator?> _coordinators;
    private readonly IReplicaGroupLocator _locator;
    private readonly MtlsOptions _mtls;
    private readonly string _nodeId;
    private readonly ReplicaGroupRegistry _registry;
    private readonly TopologyOptions _topology;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupStatusSource" /> class.</summary>
    /// <param name="registry">The replica group registry of this node.</param>
    /// <param name="topology">The configured cluster topology.</param>
    /// <param name="mtls">The cluster mTLS options used to derive effective peer URIs.</param>
    /// <param name="locator">The replica group locator naming the members of each group in slot order.</param>
    /// <param name="coordinators">Reads the running commit coordinator of a group this node leads, without the commit gate; <see langword="null" /> when none runs.</param>
    /// <param name="nodeId">The observing node identifier used for metric labels.</param>
    internal ReplicaGroupStatusSource(
        ReplicaGroupRegistry registry,
        TopologyOptions topology,
        MtlsOptions mtls,
        IReplicaGroupLocator locator,
        Func<string, ReplicaCommitCoordinator?> coordinators,
        string nodeId)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(topology);
        ArgumentNullException.ThrowIfNull(mtls);
        ArgumentNullException.ThrowIfNull(locator);
        ArgumentNullException.ThrowIfNull(coordinators);
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        _locator = locator;
        _coordinators = coordinators;
        _registry = registry;
        _topology = topology;
        _mtls = mtls;
        _nodeId = nodeId;
    }

    /// <inheritdoc />
    public async ValueTask<IReadOnlyList<ReplicaStatusSnapshot>> GetSnapshotsAsync(CancellationToken cancellationToken)
    {
        var expected = _registry.ExplicitMetadataGenesis
            ? TopologyFingerprint.FromDigest(_registry.TopologyFingerprint.Span)
            : TopologyFingerprint.CreateFromTopology(_topology, _mtls);
        var groupIds = _registry.GroupIds;
        var snapshots = new List<ReplicaStatusSnapshot>(groupIds.Count);
        for (var i = 0; i < groupIds.Count; i++)
        {
            var snapshot = await ReadGroupAsync(groupIds[i], expected, cancellationToken).ConfigureAwait(false);
            if (snapshot != null)
                snapshots.Add(snapshot.Value);
        }

        return snapshots;
    }

    /// <summary>Reads the leadership of a group from its election state.</summary>
    /// <param name="election">The election state, read before the log status.</param>
    /// <param name="currentTerm">The durable term of the group log.</param>
    /// <returns>Whether this node leads with authority, its majority contact, the highest term it saw, and its role.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The role is not a named value.</exception>
    private static (bool IsLeader, bool HasMajorityContact, ulong ObservedTerm, ReplicaElectionRole Role) Elected(
        (ReplicaGroupRole Role, bool HasAuthority, bool HasMajorityContact, ulong ObservedTerm) election,
        ulong currentTerm)
    {
        var (role, authority, contact, observed) = election;
        var reported = role switch
        {
            ReplicaGroupRole.Follower => ReplicaElectionRole.Follower,
            ReplicaGroupRole.PreCandidate => ReplicaElectionRole.PreCandidate,
            ReplicaGroupRole.Candidate => ReplicaElectionRole.Candidate,
            ReplicaGroupRole.Leader => authority ? ReplicaElectionRole.AuthorizedLeader : ReplicaElectionRole.Leader,
            _ => throw new ArgumentOutOfRangeException(nameof(election), role, "Unsupported election role."),
        };
        return (role == ReplicaGroupRole.Leader && authority, contact, Math.Max(currentTerm, observed), reported);
    }

    private async ValueTask<ReplicaStatusSnapshot?> ReadGroupAsync(string groupId, TopologyFingerprint expected, CancellationToken cancellationToken)
    {
        if (!_registry.TryGetLog(groupId, out var log))
            return null;

        // The election state is read before the log: the log persists a term before the state observes it, so a vote persisted
        // between the two reads never shows as an observed term above the durable one. A group is elected by configuration, so an
        // owner whose driver has not started yet, or has stopped, reports a follower without authority, as its committer refuses.
        var eligibility = _registry.EligibilityFor(groupId);
        (ReplicaGroupRole Role, bool HasAuthority, bool HasMajorityContact, ulong ObservedTerm)? election = null;
        if (_topology.AutomaticFailoverEnabled && eligibility.ReplicaCount >= 3)
            election = _registry.StateFor(groupId).ObserveStatus();

        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        var retention = await log.GetRetentionAsync(cancellationToken).ConfigureAwait(false);
        var readyMembers = 0;
        for (var replica = 0; replica < eligibility.ReplicaCount; replica++)
        {
            if (eligibility.CanVote(replica))
                readyMembers++;
        }

        // Without elections FollowerLogStatus.CurrentTerm is the highest term this node has observed and persisted (term validation
        // lives inside the log), so ObservedTerm mirrors it. An election driver also sees terms in replies before it persists them.
        var (isLeader, hasMajorityContact, observedTerm, role) = election is { } elected
            ? Elected(elected, status.CurrentTerm)
            : Static(groupId, readyMembers * 2 > eligibility.ReplicaCount, status.CurrentTerm);
        var running = role is ReplicaElectionRole.Leader or ReplicaElectionRole.AuthorizedLeader ? _coordinators(groupId) : null;
        var participants = running?.Eligibility ?? eligibility;
        var replicaCount = (running?.VotingRecord ?? status.VotingConfiguration) is { } configuration
            ? BitOperations.PopCount(configuration.Voting.Voters)
            : participants.ReplicaCount;
        return new ReplicaStatusSnapshot(
            _nodeId,
            groupId,
            replicaCount,
            status.CurrentTerm,
            observedTerm,
            status.LastLogIndex,
            status.CommitIndex,
            status.LastAppliedIndex,
            ReplicaTopologyMatch.MatchesFingerprint(status.TopologyFingerprint, expected.Bytes),
            ReplicaTopologyMatch.MatchesGeneration(status.ConfigurationGeneration, _topology.ConfigurationGeneration),
            status.Readiness == FollowerLogReadiness.Ready,
            isLeader,
            hasMajorityContact,
            status.MemberState)
        {
            LogBytes = retention.LogBytes,
            RetainedEntries = retention.RetainedEntries,
            IdempotencyCapacityEvictions = log.Idempotency.CapacityEvictions,
            IdempotencyOutcomeBytes = log.Idempotency.OutcomeBytes,
            SnapshotIndex = retention.SnapshotIndex,
            Role = role,
            HasAuthority = role == ReplicaElectionRole.AuthorizedLeader,
            ReportsCopies = running != null,
            Peers = running != null ? ReadPeers(groupId, participants, running, status.LastLogIndex) : [],
            WriteQuorumAvailable = running != null && participants.HasWriteMajority(running.VotingRecord?.Voting),
        };
    }

    /// <summary>Reads the leader's view of the other copies of a group it leads.</summary>
    /// <param name="groupId">The replica group identifier.</param>
    /// <param name="eligibility">The participation gate of the group.</param>
    /// <param name="coordinator">The running commit coordinator of the group, which records every follower acknowledgement.</param>
    /// <param name="lastLogIndex">The durable last log index of this node.</param>
    /// <returns>One entry per other copy, in slot order.</returns>
    private ReplicaPeerStatus[] ReadPeers(string groupId, ReplicaEligibility eligibility, ReplicaCommitCoordinator coordinator, ulong lastLogIndex)
    {
        var members = coordinator.VotingRecord is { } voting ? voting.Members.AsSpan() : _locator.GetReplicaMembers(groupId).AsSpan();
        var peers = new ReplicaPeerStatus[members.Length];
        var count = 0;
        for (var replica = 0; replica < members.Length; replica++)
        {
            if (coordinator.VotingRecord?.Voting.Contains(replica) == false || string.Equals(members[replica], _nodeId, StringComparison.Ordinal))
                continue;

            // The retained progress changes only on admission and demotion; the coordinator holds the acknowledgements of the entries since.
            // Its match index starts at the commit index for every slot, so it is real only for a ready slot, which the coordinator admitted.
            var (state, progress) = eligibility.ReadSlot(replica);
            var matched = state == ReplicaParticipantState.Ready ? Math.Max(coordinator.MatchIndexFor(replica), progress.MatchIndex) : progress.MatchIndex;
            peers[count] = new ReplicaPeerStatus(members[replica], ReplicaParticipantStateNames.Of(state), lastLogIndex > matched ? lastLogIndex - matched : 0UL);
            count++;
        }

        return count == peers.Length ? peers : peers[..count];
    }

    /// <summary>Reads the leadership of a group without an election driver: the owner leads its group statically.</summary>
    /// <param name="groupId">The replica group identifier.</param>
    /// <param name="readyMajority">Whether a majority of the slots is verified ready.</param>
    /// <param name="currentTerm">The durable term of the group log.</param>
    /// <returns>Whether this node leads, its majority contact, the observed term, and its role.</returns>
    private (bool IsLeader, bool HasMajorityContact, ulong ObservedTerm, ReplicaElectionRole Role) Static(string groupId, bool readyMajority, ulong currentTerm)
    {
        var owner = string.Equals(groupId, _nodeId, StringComparison.Ordinal);
        return (owner, readyMajority, currentTerm, owner ? ReplicaElectionRole.AuthorizedLeader : ReplicaElectionRole.Follower);
    }
}
