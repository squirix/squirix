using System;
using System.Collections.Immutable;
using System.IO;
using System.Net.Http;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Compares a learner's durable prefix against an authorized data leader before the catalog records a barrier.</summary>
internal sealed class CatalogLearnerProofObserver
{
    private static readonly TimeSpan StatusBudget = TimeSpan.FromSeconds(1);
    private readonly TimeProvider _clock;
    private readonly IReplicaBootstrapGateway _gateway;
    private readonly IGroupLeaderTable _leaders;
    private readonly ReplicaGroupRegistry _registry;
    private readonly TopologyOptions _topology;

    internal CatalogLearnerProofObserver(ReplicaGroupRegistry registry, IGroupLeaderTable leaders, IReplicaBootstrapGateway gateway, TopologyOptions topology, TimeProvider clock)
    {
        _registry = registry;
        _leaders = leaders;
        _gateway = gateway;
        _topology = topology;
        _clock = clock;
    }

    internal Task<CatalogLearnerProof?> ObserveAsync(CatalogGroupPlan group, CatalogLearnerPlan learner, CancellationToken token) =>
        ObserveAsync(group.StorageId, group.Voters, learner, token);

    internal async Task<CatalogLearnerProof?> ObserveAsync(string storageId, ImmutableArray<string> voters, CatalogLearnerPlan learner, CancellationToken token)
    {
        var header = Header(storageId);
        var statuses = await ReadGroupAsync(voters, learner.CandidateNodeId, in header, token).ConfigureAwait(false);
        if (statuses[0] is not { Ready: true, MemberState: GroupMemberState.Complete, Leads: false, CommitIndex: >= 2 } copy || !MatchesTopology(in copy, in header) ||
            copy.CommitIndex > copy.LastLogIndex)
            return null;

        for (var i = 1; i < statuses.Length; i++)
        {
            if (statuses[i] is { Leads: true, Ready: true, MemberState: GroupMemberState.Complete, Term: >= 2, CommitIndex: >= 2 } leader &&
                MatchesTopology(in leader, in header) && leader.CommitIndex <= leader.LastLogIndex && leader.Term == copy.Term)
            {
                // Both authenticated members have committed this prefix in the same group. Their uncommitted tails can move independently.
                var sharedCommit = Math.Min(leader.CommitIndex, copy.CommitIndex);
                return new CatalogLearnerProof(learner.GroupId, learner.OperationId, leader.Term, sharedCommit);
            }
        }

        return null;
    }

    internal async Task<LeaderRoute?> ObserveLeaderAsync(CatalogGroupPlacement placement, CancellationToken token)
    {
        var header = Header(placement.StorageId);
        var voters = placement.EffectiveVoters;
        var calls = new Task<ReplicaMemberStatus?>[voters.Length];
        for (var i = 0; i < voters.Length; i++)
            calls[i] = ReadAsync(voters[i], header, token);

        var statuses = await Task.WhenAll(calls).ConfigureAwait(false);
        LeaderRoute? selected = null;
        for (var i = 0; i < statuses.Length; i++)
        {
            if (statuses[i] is { Leads: true, Ready: true, MemberState: GroupMemberState.Complete, Term: >= 2 } status && MatchesTopology(in status, in header) &&
                (selected == null || status.Term > selected.Value.Term))
                selected = new LeaderRoute(voters[i], status.Term);
        }

        return selected;
    }

    internal async Task<CatalogLearnerPromotion?> ObservePromotionAsync(CatalogGroupPlan group, CatalogLearnerAssignment learner, CancellationToken token)
    {
        var header = Header(group.StorageId);
        var statuses = await ReadGroupAsync(group.Voters, learner.Plan.CandidateNodeId, in header, token).ConfigureAwait(false);
        if (statuses[0] is not { Ready: true, MemberState: GroupMemberState.Complete, CommittedVoting: { } candidate } copy || !MatchesTopology(in copy, in header) ||
            !MatchesFinalVoters(group, learner.Plan, candidate) || copy.CommitIndex < candidate.Index)
            return null;

        foreach (var status in statuses)
        {
            if (status is { Leads: true, Ready: true, MemberState: GroupMemberState.Complete, CommittedVoting: { } committed } leader && MatchesTopology(in leader, in header) &&
                candidate.SameConfiguration(committed) && committed.Index <= leader.CommitIndex && committed.Term <= leader.Term)
            {
                var promotion = new CatalogLearnerPromotion(group.GroupId, learner.Plan.OperationId, committed.Index, committed.Term);
                return promotion.Matches(learner) ? promotion : null;
            }
        }

        return null;
    }

    internal async Task<CatalogGroupProof?> ObserveReadyAsync(CatalogGroupPlan group, CancellationToken token)
    {
        var header = Header(group.StorageId);
        var reads = new Task<ReplicaMemberStatus?>[group.Voters.Length];
        for (var i = 0; i < reads.Length; i++)
            reads[i] = ReadAsync(group.Voters[i], header, token);

        foreach (var status in await Task.WhenAll(reads).ConfigureAwait(false))
        {
            if (status is { Leads: true, Ready: true, MemberState: GroupMemberState.Complete, Term: >= 2, CommitIndex: >= 2, CommittedVoting: { IsJoint: false } voting } leader &&
                leader.CommitIndex == leader.LastLogIndex && leader.Term == leader.LastLogTerm && voting.Index <= leader.CommitIndex && MatchesTopology(in leader, in header) &&
                voting.Voting == ReplicaVotingConfiguration.Stable(group.Voters.Length) && voting.Members.AsSpan().SequenceEqual(group.Voters.AsSpan()))
                return new CatalogGroupProof(group.GroupId, group.OperationId, leader.Term, leader.CommitIndex, voting.Index);
        }

        return null;
    }

    internal async Task<CatalogLearnerPromotion?> ObserveRelocationAsync(CatalogGroupPlacement placement, CancellationToken token)
    {
        var header = Header(placement.StorageId);
        var voters = RangeReplicaRelocation.FinalVoters(placement);
        var reads = new Task<ReplicaMemberStatus?>[voters.Length];
        for (var i = 0; i < voters.Length; i++)
            reads[i] = ReadAsync(voters[i], header, token);

        var replies = await Task.WhenAll(reads).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        for (var i = 0; i < replies.Length; i++)
        {
            if (replies[i] is { } status && !MatchesTopology(in status, in header))
                replies[i] = null;
        }

        return RangeReplicaRelocation.Confirm(placement, replies);
    }

    private static bool MatchesFinalVoters(CatalogGroupPlan group, CatalogLearnerPlan learner, ReplicaVotingRecord configuration)
    {
        if (configuration.IsJoint || !configuration.CanVote(learner.CandidateNodeId) || configuration.CanVote(learner.ReplacedNodeId) ||
            BitOperations.PopCount(configuration.Voting.NewVoters) != group.Voters.Length)
            return false;

        foreach (var voter in group.Voters)
        {
            if (!string.Equals(voter, learner.ReplacedNodeId, StringComparison.Ordinal) && !configuration.CanVote(voter))
                return false;
        }

        return true;
    }

    private static bool MatchesTopology(in ReplicaMemberStatus status, in ReplicaRpcHeader header) => status.RefusalCode.Length == 0 &&
                                                                                                      status.ConfigurationGeneration == header.ConfigurationGeneration &&
                                                                                                      status.TopologyFingerprint.Span.SequenceEqual(
                                                                                                          header.TopologyFingerprint.Span);

    private ReplicaRpcHeader Header(string group)
    {
        var self = _topology.NodeId;
        return new ReplicaRpcHeader(group, _registry.TopologyFingerprint, _topology.ConfigurationGeneration, 0, self, self);
    }

    private async Task<ReplicaMemberStatus?> ReadAsync(string node, ReplicaRpcHeader header, CancellationToken token)
    {
        // A local log can still be busy recovering. It must not hold the entire status round past the peer budget.
        var local = string.Equals(node, _topology.NodeId, StringComparison.Ordinal);
        using var timeout = new CancellationTokenSource(StatusBudget, _clock);
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, token);
        try
        {
            if (local)
                return await ReadLocalAsync(header.GroupId, bounded.Token).ConfigureAwait(false);

            return await _gateway.GetStatusAsync(node, header, bounded.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (!local && error is ServerCallException or IOException or HttpRequestException or TimeoutException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }

    private Task<ReplicaMemberStatus?[]> ReadGroupAsync(ImmutableArray<string> voters, string candidate, in ReplicaRpcHeader header, CancellationToken token)
    {
        var reads = new Task<ReplicaMemberStatus?>[voters.Length + 1];
        reads[0] = ReadAsync(candidate, header, token);
        for (var i = 0; i < voters.Length; i++)
            reads[i + 1] = ReadAsync(voters[i], header, token);

        return Task.WhenAll(reads);
    }

    private async Task<ReplicaMemberStatus?> ReadLocalAsync(string group, CancellationToken token)
    {
        if (!_registry.TryGetLog(group, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return new ReplicaMemberStatus(
            status.MemberState,
            status.Readiness == FollowerLogReadiness.Ready,
            status.TopologyFingerprint,
            status.ConfigurationGeneration,
            string.Empty,
            status.CurrentTerm)
        {
            Leads = _leaders.HasLocalAuthority(group, out var term) && term == status.CurrentTerm,
            CommitIndex = status.CommitIndex,
            LastLogIndex = status.LastLogIndex,
            LastLogTerm = status.LastLogTerm,
            CommittedVoting = status.VotingConfiguration is { } voting && voting.Index <= status.CommitIndex ? voting : null,
        };
    }
}
