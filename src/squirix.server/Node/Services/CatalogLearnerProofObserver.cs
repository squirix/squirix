using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Binary;

namespace Squirix.Server.Node.Services;

/// <summary>Compares a learner's durable prefix against an authorized data leader before the catalog records a barrier.</summary>
internal sealed class CatalogLearnerProofObserver
{
    private static readonly TimeSpan StatusBudget = TimeSpan.FromSeconds(1);
    private readonly ReplicaGroupRegistry _registry;
    private readonly IGroupLeaderTable _leaders;
    private readonly IReplicaBootstrapGateway _gateway;
    private readonly TopologyOptions _topology;
    private readonly TimeProvider _clock;

    internal CatalogLearnerProofObserver(
        ReplicaGroupRegistry registry, IGroupLeaderTable leaders, IReplicaBootstrapGateway gateway, TopologyOptions topology, TimeProvider clock)
    {
        _registry = registry;
        _leaders = leaders;
        _gateway = gateway;
        _topology = topology;
        _clock = clock;
    }

    internal async Task<CatalogLearnerProof?> ObserveAsync(CatalogGroupPlan group, CatalogLearnerPlan learner, CancellationToken token)
    {
        var self = _topology.NodeId;
        var header = new ReplicaRpcHeader(group.StorageId, _registry.TopologyFingerprint, _topology.ConfigurationGeneration, 0, self, self);
        var reads = new Task<ReplicaMemberStatus?>[group.Voters.Length + 1];
        reads[0] = ReadAsync(learner.CandidateNodeId, header, token);
        for (var i = 0; i < group.Voters.Length; i++)
            reads[i + 1] = ReadAsync(group.Voters[i], header, token);

        var statuses = await Task.WhenAll(reads).ConfigureAwait(false);
        if (statuses[0] is not { Ready: true, MemberState: GroupMemberState.Complete, Leads: false } copy || !MatchesTopology(in copy, in header))
            return null;

        for (var i = 1; i < statuses.Length; i++)
        {
            if (statuses[i] is { Leads: true, Ready: true, MemberState: GroupMemberState.Complete, Term: >= 2, CommitIndex: >= 2 } leader &&
                MatchesTopology(in leader, in header) && leader.CommitIndex <= leader.LastLogIndex &&
                leader.Term == copy.Term && leader.LastLogIndex == copy.LastLogIndex && leader.LastLogTerm == copy.LastLogTerm &&
                copy.CommitIndex >= leader.CommitIndex && copy.CommitIndex <= copy.LastLogIndex)
                return new CatalogLearnerProof(group.GroupId, learner.OperationId, leader.Term, leader.CommitIndex);
        }

        return null;
    }

    private static bool MatchesTopology(in ReplicaMemberStatus status, in ReplicaRpcHeader header) =>
        status.RefusalCode.Length == 0 && status.ConfigurationGeneration == header.ConfigurationGeneration &&
        status.TopologyFingerprint.Span.SequenceEqual(header.TopologyFingerprint.Span);

    private async Task<ReplicaMemberStatus?> ReadAsync(string node, ReplicaRpcHeader header, CancellationToken token)
    {
        if (string.Equals(node, _topology.NodeId, StringComparison.Ordinal))
            return await ReadLocalAsync(header.GroupId, token).ConfigureAwait(false);

        using var timeout = new CancellationTokenSource(StatusBudget, _clock);
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, token);
        try
        {
            return await _gateway.GetStatusAsync(node, header, bounded.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is ServerCallException or IOException or HttpRequestException or TimeoutException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }

    private async Task<ReplicaMemberStatus?> ReadLocalAsync(string group, CancellationToken token)
    {
        if (!_registry.TryGetLog(group, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return new ReplicaMemberStatus(status.MemberState, status.Readiness == FollowerLogReadiness.Ready, status.TopologyFingerprint, status.ConfigurationGeneration, string.Empty, status.CurrentTerm)
        {
            Leads = _leaders.HasLocalAuthority(group, out var term) && term == status.CurrentTerm,
            CommitIndex = status.CommitIndex,
            LastLogIndex = status.LastLogIndex,
            LastLogTerm = status.LastLogTerm,
        };
    }
}
