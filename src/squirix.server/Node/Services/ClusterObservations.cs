using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

/// <summary>Compact management projection of an already validated placement exchange.</summary>
internal sealed class ClusterObservations
{
    private readonly Dictionary<Guid, GroupObservation> _groups = [];
    private readonly FrozenDictionary<string, DateTimeOffset> _hosts;

    internal ClusterObservations(RangeObservation[] samples, TimeProvider clock)
    {
        Dictionary<string, DateTimeOffset> hosts = [with(StringComparer.Ordinal)];
        OldestSample = RangePlacementFence.OldestSample(samples);
        var now = clock.GetTimestamp();
        var utc = clock.GetUtcNow();
        foreach (var sample in samples)
        {
            var time = utc - clock.GetElapsedTime(sample.Demand.Ended, now);
            hosts.Add(sample.Node, time);
            foreach (var group in sample.Resources.Groups)
                Include(sample.Node, time, in group);
        }

        _hosts = hosts.ToFrozenDictionary(StringComparer.Ordinal);
    }

    internal long OldestSample { get; }

    internal static ClusterObservations? Create(RangeObservation[]? samples, TimeProvider clock) =>
        samples is { Length: > 0 } ? new ClusterObservations(samples, clock) : null;

    internal DateTimeOffset? LastObserved(string nodeId) => _hosts.TryGetValue(nodeId, out var time) ? time : null;

    internal void Apply(ClusterReadView view, string localNodeId)
    {
        if ((view.Members ?? view.Topology?.Members) is { } members)
        {
            foreach (var member in members)
                member.LastObservedAtUtc = LastObserved(member.NodeId);
        }

        if ((view.Groups ?? view.Topology?.DataGroups) is { } groups)
        {
            foreach (var group in groups)
                group.Observation = ForGroup(group, localNodeId);
        }
    }

    private GroupObservation? ForGroup(ReplicaGroup group, string localNodeId)
    {
        if (group.GroupId is not { } id || !_groups.TryGetValue(id, out var sample))
            return null;

        if (group.LocalReplica is not { } local)
            return group.VoterIds.AsSpan().Contains(localNodeId) ? null : sample;

        var leader = local.ConfirmedLeaderId ?? local.LeaderHintId;
        return local.CurrentTerm == sample.Term && (leader == null || string.Equals(leader, sample.LeaderId, StringComparison.Ordinal))
            ? sample
            : null;
    }

    private void Include(string node, DateTimeOffset time, in RangeGroupResources group)
    {
        var prior = _groups.GetValueOrDefault(group.GroupId);
        var backlog = prior?.FollowerBacklog ?? [];
        if (!string.Equals(node, group.LeaderId, StringComparison.Ordinal))
            backlog = backlog.Add(node, group.LagEntries);

        _groups[group.GroupId] = new GroupObservation(group.LeaderId!)
        {
            Term = group.Term,
            ObservedAtUtc = prior != null && prior.ObservedAtUtc < time ? prior.ObservedAtUtc : time,
            MaxLagEntries = Math.Max(prior?.MaxLagEntries ?? 0, group.LagEntries),
            FollowerBacklog = backlog,
        };
    }
}
