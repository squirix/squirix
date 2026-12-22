using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json.Serialization;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Memory and disk bytes, CPU and network rates, and flush time in a fixed policy window.</summary>
internal readonly record struct RangePlacementResources(long Memory, long Disk, long Cpu, long Network, long Flush)
{
    internal bool Positive => Memory > 0 && Disk > 0 && Cpu > 0 && Network > 0 && Flush > 0;

    internal bool Nonnegative => Memory >= 0 && Disk >= 0 && Cpu >= 0 && Network >= 0 && Flush >= 0;
}

/// <summary>Operator-pinned disk write envelope and equal-load foreground control. Never learned from a slow window.</summary>
internal sealed record RangeForegroundBudget(
    long DiskBytesPerSecond, long ReservedDiskBytesPerSecond, long ControlP99Ticks, long ControlRequestsPerSecond)
{
    internal bool Valid => DiskBytesPerSecond > 0 && ReservedDiskBytesPerSecond >= 0 &&
        ReservedDiskBytesPerSecond < DiskBytesPerSecond && ControlP99Ticks > 0 && ControlRequestsPerSecond > 0;
}

/// <summary>Reserve external and in-flight work once. Per-replica demand includes promotion to leader during recovery.</summary>
internal sealed record RangePlacementBudgetHost(
    string NodeId, Guid Incarnation, string Host, string Domain, bool Eligible, int ReplicaLimit, int LeaderLimit,
    RangePlacementResources Capacity, RangePlacementResources Reserved, RangePlacementResources PerReplica, ulong EnrolledAt = 0)
{
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RangeForegroundBudget? Foreground { get; init; }

    internal bool Fits(int count, int retained = 0, int copies = 0, bool admission = false) =>
        count <= ReplicaLimit &&
        FitsBytes(Capacity.Memory, Reserved.Memory, PerReplica.Memory, (Int128)count + retained + copies, admission) &&
        FitsBytes(Capacity.Disk, Reserved.Disk, PerReplica.Disk, (Int128)count + retained + copies, admission) &&
        FitsRate(Capacity.Cpu, Reserved.Cpu, PerReplica.Cpu, count, copies) &&
        FitsRate(Capacity.Network, Reserved.Network, PerReplica.Network, count, copies) &&
        FitsRate(Capacity.Flush, Reserved.Flush, PerReplica.Flush, count, copies);

    // At most one outbound snapshot (compaction or repair) and one inbound rebuild may coexist.
    // Their peak must fit even when two replica envelopes exceed the usual 20% reserve.
    private static bool FitsBytes(long capacity, long reserved, long unit, Int128 copies, bool admission)
    {
        var used = reserved + (copies * unit);
        return used * 5 < (Int128)capacity * 4 && (!admission || used + ((Int128)2 * unit) <= capacity);
    }

    private static bool FitsRate(long capacity, long reserved, long unit, int replicas, int copies) =>
        reserved + (((Int128)replicas + copies) * unit) <= capacity && (Int128)copies * unit * 10 <= capacity;
}

/// <summary>Admission projection only. Never used to veto elections or recovery of an existing assignment.</summary>
internal sealed record RangePlacementBudget(
    int Version, int ReplicaCount, int GroupLimit, int MinimumDomains, int MinimumSurvivors,
    ImmutableArray<RangePlacementBudgetHost> Hosts)
{
    internal void Validate()
    {
        if (Version != 1 || ReplicaCount is not (3 or 4 or 5) || GroupLimit is < 1 or > 256 ||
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
                !host.Capacity.Positive || !host.PerReplica.Positive || !host.Reserved.Nonnegative || host.Foreground is { Valid: false } ||
                (host.EnrolledAt != 0 && (!CatalogNodeIdentity.IsValidNodeId(host.Host) || !CatalogNodeIdentity.IsValidNodeId(host.Domain) ||
                    !host.Eligible || host.Foreground is not { Valid: true } || !host.Fits(1, copies: 1, admission: true))))
                throw new InvalidDataException("Invalid or ambiguous range placement host.");
        }
    }

    internal bool SameAs(RangePlacementBudget other) =>
        Version == other.Version && ReplicaCount == other.ReplicaCount && GroupLimit == other.GroupLimit &&
        MinimumDomains == other.MinimumDomains && MinimumSurvivors == other.MinimumSurvivors &&
        Hosts.IsDefault == other.Hosts.IsDefault && Hosts.AsSpan().SequenceEqual(other.Hosts.AsSpan());

    internal bool Extends(RangePlacementBudget prior, ulong previous)
    {
        if (Hosts.IsDefault || Hosts.Length < prior.Hosts.Length ||
            !(this with { Hosts = prior.Hosts }).SameAs(prior) ||
            !Hosts.AsSpan(0, prior.Hosts.Length).SequenceEqual(prior.Hosts.AsSpan()))
            return false;

        for (int i = prior.Hosts.Length; i < Hosts.Length; i++)
        {
            if (Hosts[i].EnrolledAt <= previous)
                return false;
            previous = Hosts[i].EnrolledAt;
        }

        return true;
    }

    // Both the operator preview and deterministic replay require the same prior join.
    // A prepared host must be able to receive at least one learner alongside its staging copy.
    internal RangePlacementBudget? Enroll(CatalogCheckpoint state, RangePlacementBudgetHost host, ulong index)
    {
        if (state.Ranges is not { Revision: > 0 } || index <= state.Revision || host.EnrolledAt != 0)
            return null;

        var next = this with { Hosts = Hosts.Add(host with { EnrolledAt = index }) };
        return next.FitsExisting(state with { Revision = index }) ? next : null;
    }

    internal bool FitsExisting(CatalogCheckpoint state)
    {
        if (!Project(state, null, null))
            return false;

        ulong previous = 0;
        foreach (var host in Hosts)
        {
            if (host.EnrolledAt == 0 && previous == 0)
                continue;

            if (host.EnrolledAt <= previous || host.EnrolledAt > state.Revision ||
                state.Membership?.FindAdmission(host.NodeId) is not { } admission ||
                admission.OperationId == Guid.Empty || admission.Revision >= host.EnrolledAt ||
                admission.Node.Incarnation != host.Incarnation)
                return false;

            previous = host.EnrolledAt;
        }

        return true;
    }

    internal bool Allows(CatalogCheckpoint state, CatalogGroupPlan candidate)
    {
        // A committed expansion needs both staging copies and the coordinator spool
        // again after each release. Do not spend that headroom between batches.
        if (state.Ranges?.Metadata.Expansion is { Completed: 0 } ||
            state.Membership is not { } membership || candidate.GroupId == Guid.AllBitsSet ||
            !candidate.IsValid(membership) || state.Groups?.FindPlacement(candidate.GroupId) != null)
            return false;

        return Project(state, candidate, null);
    }

    internal bool AllowsLearner(CatalogCheckpoint state, CatalogLearnerPlan learner)
    {
        if (state.Ranges?.Metadata.Expansion is { Completed: 0 } || state.Membership is not { } membership ||
            state.Groups?.FindPlacement(learner.GroupId) is not { Proof: not null } placement ||
            !placement.CanAssign(learner, membership) ||
            RangeGroupLifecycle.IsDraining(state, learner.GroupId) ||
            RangeDecisionLedger.Uses(state, learner.GroupId))
            return false;

        return Project(state, null, learner);
    }

    internal bool AllowsTransfer(CatalogCheckpoint state, Guid source, Guid target) =>
        AllowsTransfers(state, [(source, target)]);

    // The coordinator also receives a spool. Include every possible leader for a retry after election.
    internal long TransferBytes(CatalogCheckpoint state, Guid source, Guid target)
    {
        if (state.Groups?.FindPlacement(source) is not { } from ||
            state.Groups.FindPlacement(target) is not { } to || state.Membership == null)
            return 0;

        long limit = long.MaxValue;
        foreach (var voter in from.EffectiveVoters)
            Include(voter);
        foreach (var voter in to.EffectiveVoters)
            Include(voter);
        foreach (var node in state.Membership.Admissions)
        {
            if (state.MetadataVoting?.CanVote(node.Node.NodeId) ?? node.OperationId == Guid.Empty)
                Include(node.Node.NodeId);
        }

        return limit;

        void Include(string voter)
        {
            foreach (var host in Hosts)
            {
                if (host.NodeId != voter || state.Membership.FindNode(voter)?.Incarnation != host.Incarnation)
                    continue;

                limit = Math.Min(limit, host.PerReplica.Disk);
                return;
            }

            limit = 0;
        }
    }

    internal bool AllowsTransfers(CatalogCheckpoint state, ReadOnlySpan<(Guid Source, Guid Target)> pending) =>
        !pending.IsEmpty && FitsExisting(state) && Project(state, null, null, pending);

    private bool Project(CatalogCheckpoint state, CatalogGroupPlan? candidate, CatalogLearnerPlan? learner,
        ReadOnlySpan<(Guid Source, Guid Target)> pendingCopies = default)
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
        var copies = new Dictionary<string, int>(StringComparer.Ordinal);
        bool admission = candidate != null || learner != null || !pendingCopies.IsEmpty;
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
                foreach (var previous in placement.PriorLearners)
                {
                    if (previous.Plan.OperationId == proposed || !Retain(previous.Plan.ReplacedNodeId))
                        return false;
                }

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
                // Every current voter can become the sender after an election. Reserve a
                // snapshot on each and a staging copy beside the new learner's own data.
                if (admission && (!Copy(placement.Plan.GroupId) || !Stage(pending.CandidateNodeId)))
                    return false;

                var preferred = replacement.Contains(placement.Plan.PreferredLeader) ? placement.Plan.PreferredLeader : replacement[0];
                if (placement.PreferredVoter != preferred && !ReserveLeadership(preferred))
                    return false;
            }
        }

        // Never block recovery of an existing decision. For new work reserve the source export and
        // target staging separately, even on a shared voter, until the catalog records cleanup.
        if (admission)
        {
            if (state.Ranges is { } ranges)
            {
                foreach (var item in ranges.Metadata.Decisions)
                {
                    if (item.Released == 0 && item.Change.IsTransfer &&
                        (!Copy(item.Change.Parents[0].Owner) || !Copy(item.Change.Successors[0].Owner) || !Spool()))
                        return false;
                }
            }

            foreach (var (source, target) in pendingCopies)
            {
                if (source == target || !Copy(source) || !Copy(target) || !Spool())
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

        bool Spool()
        {
            if (state.Membership == null)
                return false;
            foreach (var node in state.Membership.Admissions)
            {
                string voter = node.Node.NodeId;
                if (!(state.MetadataVoting?.CanVote(voter) ?? node.OperationId == Guid.Empty))
                    continue;
                if (!Retain(voter) || !hosts[voter].Fits(replicas.GetValueOrDefault(voter), retained[voter],
                    copies.GetValueOrDefault(voter), admission: true))
                    return false;
            }

            return true;
        }

        bool Copy(Guid group)
        {
            if (state.Groups?.FindPlacement(group) is not { Proof: not null } placement ||
                RangeGroupLifecycle.IsRetired(state, group))
                return false;

            foreach (var voter in placement.EffectiveVoters)
            {
                if (!Stage(voter))
                    return false;
            }

            return true;
        }

        bool Stage(string node)
        {
            copies[node] = copies.GetValueOrDefault(node) + 1;
            return hosts[node].Fits(replicas[node], retained.GetValueOrDefault(node), copies[node], admission: true);
        }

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
            return host.Fits(replicas.GetValueOrDefault(node), retained[node], copies.GetValueOrDefault(node), admission);
        }

        bool Charge(string node, bool preferred)
        {
            if (!hosts.TryGetValue(node, out var host) || !host.Eligible ||
                state.Membership?.FindNode(node)?.Incarnation != host.Incarnation)
                return false;

            replicas[node] = replicas.GetValueOrDefault(node) + 1;
            return host.Fits(replicas[node], retained.GetValueOrDefault(node), copies.GetValueOrDefault(node), admission) &&
                (!preferred || ReserveLeadership(node));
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
