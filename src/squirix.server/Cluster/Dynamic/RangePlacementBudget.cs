using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Memory and disk bytes, CPU and network rates, and flush time in a fixed policy window.</summary>
internal readonly record struct RangePlacementResources(long Memory, long Disk, long Cpu, long Network, long Flush)
{
    internal bool Positive => Memory > 0 && Disk > 0 && Cpu > 0 && Network > 0 && Flush > 0;

    internal bool Nonnegative => Memory >= 0 && Disk >= 0 && Cpu >= 0 && Network >= 0 && Flush >= 0;
}

/// <summary>Reserve external and in-flight work once. Per-replica demand includes promotion to leader during recovery.</summary>
internal sealed record RangePlacementBudgetHost(
    string NodeId, Guid Incarnation, string Host, string Domain, bool Eligible, int ReplicaLimit, int LeaderLimit,
    RangePlacementResources Capacity, RangePlacementResources Reserved, RangePlacementResources PerReplica)
{
    internal bool Fits(int count, int retained = 0) =>
        count <= ReplicaLimit &&
        ((Int128)Reserved.Memory + (((Int128)count + retained) * PerReplica.Memory)) * 5 < (Int128)Capacity.Memory * 4 &&
        ((Int128)Reserved.Disk + (((Int128)count + retained) * PerReplica.Disk)) * 5 < (Int128)Capacity.Disk * 4 &&
        (Int128)Reserved.Cpu + ((Int128)count * PerReplica.Cpu) <= Capacity.Cpu &&
        (Int128)Reserved.Network + ((Int128)count * PerReplica.Network) <= Capacity.Network &&
        (Int128)Reserved.Flush + ((Int128)count * PerReplica.Flush) <= Capacity.Flush;
}

/// <summary>Admission projection only. Never used to veto elections or recovery of an existing assignment.</summary>
internal sealed record RangePlacementBudget(
    int Version, int ReplicaCount, int GroupLimit, int MinimumDomains, int MinimumSurvivors,
    ImmutableArray<RangePlacementBudgetHost> Hosts)
{
    internal void Validate()
    {
        if (Version != 1 || ReplicaCount is not (3 or 5) || GroupLimit is < 1 or > 256 ||
            MinimumDomains < 1 || MinimumDomains > ReplicaCount ||
            MinimumSurvivors <= ReplicaCount / 2 || MinimumSurvivors >= ReplicaCount || Hosts.IsDefaultOrEmpty)
            throw new InvalidDataException("Invalid range placement policy.");

        var nodes = new HashSet<string>(StringComparer.Ordinal);
        var incarnations = new HashSet<Guid>();
        var physical = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var host in Hosts)
        {
            if (host == null || string.IsNullOrWhiteSpace(host.NodeId) || !nodes.Add(host.NodeId) ||
                host.Incarnation == Guid.Empty || !incarnations.Add(host.Incarnation) ||
                string.IsNullOrWhiteSpace(host.Host) || host.Host.Trim() != host.Host || !physical.Add(host.Host) ||
                string.IsNullOrWhiteSpace(host.Domain) || host.Domain.Trim() != host.Domain ||
                host.ReplicaLimit is < 1 or > 64 || host.LeaderLimit is < 1 or > 32 || host.LeaderLimit > host.ReplicaLimit ||
                !host.Capacity.Positive || !host.PerReplica.Positive || !host.Reserved.Nonnegative)
                throw new InvalidDataException("Invalid or ambiguous range placement host.");
        }
    }

    internal bool SameAs(RangePlacementBudget other) =>
        Version == other.Version && ReplicaCount == other.ReplicaCount && GroupLimit == other.GroupLimit &&
        MinimumDomains == other.MinimumDomains && MinimumSurvivors == other.MinimumSurvivors &&
        Hosts.IsDefault == other.Hosts.IsDefault && Hosts.AsSpan().SequenceEqual(other.Hosts.AsSpan());

    internal bool FitsExisting(CatalogCheckpoint state) => Project(state, null, null);

    internal bool Allows(CatalogCheckpoint state, CatalogGroupPlan candidate)
    {
        if (state.Membership is not { } membership || candidate.GroupId == Guid.AllBitsSet ||
            !candidate.IsValid(membership) || state.Groups?.FindPlacement(candidate.GroupId) != null)
            return false;

        return Project(state, candidate, null);
    }

    internal bool AllowsLearner(CatalogCheckpoint state, CatalogLearnerPlan learner)
    {
        if (state.Membership is not { } membership ||
            state.Groups?.FindPlacement(learner.GroupId) is not { Proof: not null, Learner: null } placement ||
            !learner.Matches(placement.Plan, membership) || RangeGroupLifecycle.IsDraining(state, learner.GroupId) ||
            RangeDecisionLedger.Uses(state, learner.GroupId))
            return false;

        return Project(state, null, learner);
    }

    private bool Project(CatalogCheckpoint state, CatalogGroupPlan? candidate, CatalogLearnerPlan? learner)
    {
        try
        {
            Validate();
        }
        catch (InvalidDataException)
        {
            return false;
        }

        var hosts = new Dictionary<string, RangePlacementBudgetHost>(StringComparer.Ordinal);
        foreach (var host in Hosts)
            hosts.Add(host.NodeId, host);

        int groups = candidate == null ? 0 : 1;
        var proposed = candidate?.OperationId ?? learner?.OperationId;
        var replicas = new Dictionary<string, int>(StringComparer.Ordinal);
        var retained = new Dictionary<string, int>(StringComparer.Ordinal);
        var leaders = new Dictionary<string, int>(StringComparer.Ordinal);
        if (state.Groups is { } directory)
        {
            foreach (var placement in directory.Placements)
            {
                if (proposed.HasValue && (placement.Plan.OperationId == proposed || placement.Learner?.Plan.OperationId == proposed))
                    return false;

                if (placement.Plan.GroupId == Guid.AllBitsSet || placement.Plan.Voters.Length != ReplicaCount)
                    return false;

                // A tombstone or a new configuration removes authority, not the physical copy.
                // Retain every former replica until the catalog has explicit cleanup evidence.
                bool retired = RangeGroupLifecycle.IsRetired(state, placement.Plan.GroupId);
                if (placement.Learner is { Promotion: not null } promoted && !Retain(promoted.Plan.ReplacedNodeId))
                    return false;

                // Include unready groups and draining groups until the terminal retirement proof.
                if (!retired && ++groups > GroupLimit)
                    return false;

                foreach (var voter in placement.EffectiveVoters)
                {
                    if (retired ? !Retain(voter) : !Charge(voter, voter == placement.PreferredVoter))
                        return false;
                }

                if (!HasSpread(placement.EffectiveVoters))
                    return false;
                if (retired)
                {
                    if (placement.Learner is { Promotion: null })
                        return false;
                    continue;
                }

                var pending = placement.Learner is { Promotion: null } assignment ? assignment.Plan :
                    learner?.GroupId == placement.Plan.GroupId ? learner : null;
                if (pending == null)
                    continue;

                // The old voter remains charged throughout learner catch-up and joint consensus.
                var replacement = placement.EffectiveVoters.Replace(pending.ReplacedNodeId, pending.CandidateNodeId);
                if (!Charge(pending.CandidateNodeId, false) || !HasSpread(replacement))
                    return false;

                if (placement.PreferredVoter == pending.ReplacedNodeId && !ReserveLeadership(replacement[0]))
                    return false;
            }
        }

        if (candidate == null)
            return true;

        foreach (var voter in candidate.Voters)
        {
            if (!Charge(voter, voter == candidate.PreferredLeader))
                return false;
        }

        return HasSpread(candidate.Voters);

        bool ReserveLeadership(string node)
        {
            leaders[node] = leaders.GetValueOrDefault(node) + 1;
            return leaders[node] <= hosts[node].LeaderLimit;
        }

        bool Retain(string node)
        {
            if (!hosts.TryGetValue(node, out var host) || state.Membership?.FindNode(node)?.Incarnation != host.Incarnation)
                return false;

            retained[node] = retained.GetValueOrDefault(node) + 1;
            return host.Fits(replicas.GetValueOrDefault(node), retained[node]);
        }

        bool Charge(string node, bool preferred)
        {
            if (!hosts.TryGetValue(node, out var host) || !host.Eligible ||
                state.Membership?.FindNode(node)?.Incarnation != host.Incarnation)
                return false;

            replicas[node] = replicas.GetValueOrDefault(node) + 1;
            return host.Fits(replicas[node], retained.GetValueOrDefault(node)) && (!preferred || ReserveLeadership(node));
        }

        bool HasSpread(ImmutableArray<string> voters)
        {
            if (voters.Length != ReplicaCount)
                return false;

            var counts = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            foreach (var voter in voters)
            {
                var domain = hosts[voter].Domain;
                counts[domain] = counts.GetValueOrDefault(domain) + 1;
                if (ReplicaCount - counts[domain] < MinimumSurvivors)
                    return false;
            }

            return counts.Count >= MinimumDomains;
        }
    }
}
