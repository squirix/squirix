using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Admission projection only. Never used to veto elections or recovery of an existing assignment.</summary>
/// <param name="Version">Budget format version.</param>
/// <param name="ReplicaCount">Replicas per group.</param>
/// <param name="GroupLimit">Maximum group count.</param>
/// <param name="MinimumDomains">Minimum failure domain count.</param>
/// <param name="MinimumSurvivors">Minimum surviving replicas.</param>
/// <param name="Hosts">Enrolled host envelopes.</param>
internal sealed record RangePlacementBudget(int Version, int ReplicaCount, int GroupLimit, int MinimumDomains, int MinimumSurvivors, ImmutableArray<RangePlacementBudgetHost> Hosts)
{
    internal bool Allows(CatalogCheckpoint state, CatalogGroupPlan candidate)
    {
        // A committed expansion needs both staging copies and the coordinator spool
        // again after each release. Do not spend that headroom between batches.
        return state.Ranges?.Metadata.Expansion is not { Completed: 0 } && state.Membership is { } membership && candidate.GroupId != Guid.AllBitsSet &&
               candidate.IsValid(membership) && state.Groups?.FindPlacement(candidate.GroupId) == null && Project(state, candidate, null);
    }

    internal bool AllowsLearner(CatalogCheckpoint state, CatalogLearnerPlan learner)
    {
        return state.Ranges?.Metadata.Expansion is not { Completed: 0 } && state.Membership is { } membership &&
               state.Groups?.FindPlacement(learner.GroupId) is { Proof: not null } placement && placement.CanAssign(learner, membership) &&
               !RangeGroupLifecycle.IsDraining(state, learner.GroupId) && !RangeDecisionLedger.Uses(state, learner.GroupId) && Project(state, null, learner);
    }

    internal ImmutableArray<RangePlacementBudgetHost> ActiveHosts(CatalogMembership? membership) =>
        membership?.Retirements.IsEmpty == false ? Hosts.RemoveAll(host => membership.IsRetired(host.NodeId)) : Hosts;

    internal bool AllowsRemovalStep(CatalogCheckpoint state, CatalogLearnerPlan learner, ImmutableArray<CatalogLearnerPlan>.Builder earlier)
    {
        var allowed = AllowsLearner(state, learner);
        if (!allowed || earlier.Count == 0)
            return allowed;

        // Previous steps keep their new replicas, but their temporary snapshot and staging space is reusable.
        var projection = new Projection(this, state, true);
        foreach (var step in earlier)
        {
            if (!projection.ReserveReplacement(step))
                return false;
        }

        return projection.Fits(null, learner, []);
    }

    internal bool AllowsTransfer(CatalogCheckpoint state, Guid source, Guid target) => AllowsTransfers(state, [(source, target)]);

    internal bool AllowsTransfers(CatalogCheckpoint state, ReadOnlySpan<(Guid Source, Guid Target)> pending) =>
        !pending.IsEmpty && FitsExisting(state) && Project(state, null, null, pending);

    /// <summary>
    /// Both the operator preview and deterministic replay require the same prior join.
    /// A prepared host must be able to receive at least one learner alongside its staging copy.
    /// </summary>
    /// <param name="state">The catalog state for this operation.</param>
    /// <param name="host">The host under consideration.</param>
    /// <param name="index">The log or inventory position to inspect.</param>
    /// <returns>The revised budget, or null if enrollment is unavailable.</returns>
    internal RangePlacementBudget? Enroll(CatalogCheckpoint state, RangePlacementBudgetHost host, ulong index)
    {
        if (state.Ranges is not { Revision: > 0 } || index <= state.Revision || host.EnrolledAt != 0 || host.UpdatedAt != 0 || state.Membership?.IsRetired(host.NodeId) == true)
            return null;

        var next = this with { Hosts = Hosts.Add(host with { EnrolledAt = index }) };
        return next.FitsExisting(state with { Revision = index }) ? next : null;
    }

    internal RangePlacementBudget? Update(CatalogCheckpoint state, RangePlacementBudgetHost desired, ulong index)
    {
        if (state.Ranges is not { Revision: > 0 } ranges || index <= state.Revision || desired.UpdatedAt != 0 || desired.EnrolledAt != 0 ||
            ranges.Metadata is { Expansion.Completed: 0 } or { Removal: not null } or { Placement.Pending: not null } ||
            string.IsNullOrWhiteSpace(desired.NodeId) || state.Membership?.FindNode(desired.NodeId)?.Incarnation != desired.Incarnation)
            return null;

        for (var i = 0; i < Hosts.Length; i++)
        {
            var old = Hosts[i];
            if (!desired.SameIdentity(old))
                continue;

            var host = desired with { EnrolledAt = old.EnrolledAt, UpdatedAt = old.UpdatedAt };
            if (host == old)
                return this;

            if (old.Foreground != null && host.Foreground == null)
                return null;

            var next = this with { Hosts = Hosts.SetItem(i, host with { UpdatedAt = index }) };
            return next.CanReplace(state, host, index) ? next : null;
        }

        return null;
    }

    internal bool Extends(RangePlacementBudget prior, ulong previous)
    {
        if (Hosts.IsDefault || Hosts.Length < prior.Hosts.Length || !(this with { Hosts = prior.Hosts }).SameAs(prior))
            return false;

        for (var i = 0; i < prior.Hosts.Length; i++)
        {
            var old = prior.Hosts[i];
            var next = Hosts[i];
            if (next != old && (next.UpdatedAt <= previous || next.UpdatedAt <= old.UpdatedAt || next.EnrolledAt != old.EnrolledAt ||
                                !next.SameIdentity(old) || (old.Foreground != null && next.Foreground == null)))
                return false;
        }

        for (var i = prior.Hosts.Length; i < Hosts.Length; i++)
        {
            if (Hosts[i].EnrolledAt <= previous)
                return false;
            previous = Hosts[i].EnrolledAt;
        }

        return true;
    }

    internal bool FitsExisting(CatalogCheckpoint state)
    {
        if (!Project(state, null, null))
            return false;

        ulong previous = 0;
        foreach (var host in Hosts)
        {
            if (host.UpdatedAt != 0 && (host.UpdatedAt <= Math.Max(1UL, host.EnrolledAt) || host.UpdatedAt > state.Revision || state.Ranges is not { Revision: > 0 }))
                return false;

            if (host.EnrolledAt == 0 && previous == 0)
                continue;

            if (host.EnrolledAt <= previous || host.EnrolledAt > state.Revision || state.Membership?.HistoricalAdmission(host.NodeId) is not { } admission ||
                admission.OperationId == Guid.Empty || admission.Revision >= host.EnrolledAt || admission.Node.Incarnation != host.Incarnation)
                return false;

            previous = host.EnrolledAt;
        }

        return true;
    }

    internal bool SameAs(RangePlacementBudget other) => Version == other.Version && ReplicaCount == other.ReplicaCount && GroupLimit == other.GroupLimit &&
                                                        MinimumDomains == other.MinimumDomains && MinimumSurvivors == other.MinimumSurvivors &&
                                                        Hosts.IsDefault == other.Hosts.IsDefault && Hosts.AsSpan().SequenceEqual(other.Hosts.AsSpan());

    /// <summary>The coordinator also receives a spool. Include every possible leader for a retry after election.</summary>
    /// <param name="state">The catalog state for this operation.</param>
    /// <param name="source">The source of the operation.</param>
    /// <param name="target">The destination of the operation.</param>
    /// <returns>The estimated transfer size in bytes.</returns>
    internal long TransferBytes(CatalogCheckpoint state, Guid source, Guid target)
    {
        if (state.Groups?.FindPlacement(source) is not { } from || state.Groups.FindPlacement(target) is not { } to || state.Membership == null)
            return 0;

        var limit = long.MaxValue;
        foreach (var voter in from.EffectiveVoters)
            Include(voter);
        foreach (var voter in to.EffectiveVoters)
            Include(voter);
        foreach (var node in state.Membership.Admissions)
        {
            if (!state.Membership.IsRetired(node.Node.NodeId) && (state.MetadataVoting?.CanVote(node.Node.NodeId) ?? node.OperationId == Guid.Empty))
                Include(node.Node.NodeId);
        }

        return limit;

        void Include(string voter)
        {
            foreach (var host in Hosts)
            {
                if (!string.Equals(host.NodeId, voter, StringComparison.Ordinal) || state.Membership.FindNode(voter)?.Incarnation != host.Incarnation)
                    continue;

                limit = Math.Min(limit, host.PerReplica.Disk);
                return;
            }

            limit = 0;
        }
    }

    internal void Validate()
    {
        if (Version != 1 || ReplicaCount is not (3 or 4 or 5) || GroupLimit is < 1 or > 256 || MinimumDomains < 1 || MinimumDomains > ReplicaCount ||
            MinimumSurvivors <= ReplicaCount / 2 || MinimumSurvivors >= ReplicaCount || Hosts.IsDefaultOrEmpty)
            throw new InvalidDataException("Invalid range placement policy.");

        var nodes = new HashSet<string>(StringComparer.Ordinal);
        var incarnations = new HashSet<Guid>();
        var physical = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var host in Hosts)
        {
            if (host == null || string.IsNullOrWhiteSpace(host.NodeId) || !nodes.Add(host.NodeId) || host.Incarnation == Guid.Empty || !incarnations.Add(host.Incarnation) ||
                string.IsNullOrWhiteSpace(host.Host) || !string.Equals(host.Host.Trim(), host.Host, StringComparison.Ordinal) || !physical.Add(host.Host) ||
                string.IsNullOrWhiteSpace(host.Domain) || !string.Equals(host.Domain.Trim(), host.Domain, StringComparison.Ordinal) || host.ReplicaLimit is < 1 or > 64 ||
                host.LeaderLimit is < 1 or > 32 || host.LeaderLimit > host.ReplicaLimit || !host.Capacity.Positive || !host.PerReplica.Positive || !host.Reserved.Nonnegative ||
                host.Foreground is { Valid: false } || (host.EnrolledAt != 0 && (!CatalogNodeIdentity.IsValidNodeId(host.Host) || !CatalogNodeIdentity.IsValidNodeId(host.Domain) ||
                                                                                 !host.Eligible || host.Foreground is not { Valid: true } || !host.Fits(
                                                                                     1,
                                                                                     copies: 1,
                                                                                     admission: true))))
                throw new InvalidDataException("Invalid or ambiguous range placement host.");
        }
    }

    private bool CanReplace(CatalogCheckpoint state, RangePlacementBudgetHost host, ulong index) =>
        FitsExisting(state with { Revision = index }) && host.Fits(1, admission: true) && new Projection(this, state, true).Fits(null, null, []);

    private bool Project(CatalogCheckpoint state, CatalogGroupPlan? candidate, CatalogLearnerPlan? learner, ReadOnlySpan<(Guid Source, Guid Target)> pendingCopies = default)
    {
        try
        {
            Validate();
        }
        catch (InvalidDataException)
        {
            return false;
        }

        var projection = new Projection(this, state, candidate != null || learner != null || !pendingCopies.IsEmpty);
        return projection.Fits(candidate, learner, pendingCopies);
    }

    private sealed class Projection
    {
        private readonly bool _admission;
        private readonly RangePlacementBudget _budget;
        private readonly Dictionary<string, int> _copies;
        private readonly FrozenDictionary<string, RangePlacementBudgetHost> _hosts;
        private readonly Dictionary<string, int> _leaders;
        private readonly Dictionary<string, int> _replicas;
        private readonly Dictionary<string, int> _retained;
        private readonly CatalogCheckpoint _state;

        internal Projection(RangePlacementBudget budget, CatalogCheckpoint state, bool admission)
        {
            _budget = budget;
            _state = state;
            _admission = admission;
            _hosts = budget.Hosts.ToFrozenDictionary(static host => host.NodeId, StringComparer.Ordinal);
            _replicas = new Dictionary<string, int>(budget.Hosts.Length, StringComparer.Ordinal);
            _retained = new Dictionary<string, int>(budget.Hosts.Length, StringComparer.Ordinal);
            _copies = new Dictionary<string, int>(budget.Hosts.Length, StringComparer.Ordinal);
            _leaders = new Dictionary<string, int>(budget.Hosts.Length, StringComparer.Ordinal);
        }

        internal bool Fits(CatalogGroupPlan? candidate, CatalogLearnerPlan? learner, ReadOnlySpan<(Guid Source, Guid Target)> pendingCopies)
        {
            var groups = candidate == null ? 0 : 1;
            var proposed = candidate?.OperationId ?? learner?.OperationId;
            if (_state.Groups is { } directory)
            {
                foreach (var placement in directory.Placements)
                {
                    if (!Include(placement, proposed, learner, ref groups))
                        return false;
                }
            }

            if (_admission && !ReserveCopies(pendingCopies))
                return false;

            if (candidate == null)
                return true;

            foreach (var voter in candidate.Voters)
            {
                if (!Charge(voter, string.Equals(voter, candidate.PreferredLeader, StringComparison.Ordinal)))
                    return false;
            }

            return HasSpread(candidate.Voters);
        }

        internal bool ReserveReplacement(CatalogLearnerPlan step)
        {
            var placement = _state.Groups!.FindPlacement(step.GroupId)!;
            var voters = placement.EffectiveVoters.Replace(step.ReplacedNodeId, step.CandidateNodeId, StringComparer.Ordinal);
            return Charge(step.CandidateNodeId, false) && ReservePreferred(placement, voters);
        }

        private static CatalogLearnerPlan? ProposedLearner(CatalogGroupPlacement placement, CatalogLearnerPlan? learner) =>
            learner?.GroupId == placement.Plan.GroupId ? learner : null;

        private bool Charge(string node, bool preferred)
        {
            if (!_hosts.TryGetValue(node, out var host) || !host.Eligible || _state.Membership?.FindNode(node)?.Incarnation != host.Incarnation)
                return false;

            _replicas[node] = _replicas.GetValueOrDefault(node) + 1;
            return host.Fits(_replicas[node], _retained.GetValueOrDefault(node), _copies.GetValueOrDefault(node), _admission) && (!preferred || ReserveLeadership(node));
        }

        private bool Copy(Guid group)
        {
            if (_state.Groups?.FindPlacement(group) is not { Proof: not null } placement || RangeGroupLifecycle.IsRetired(_state, group))
                return false;

            foreach (var voter in placement.EffectiveVoters)
            {
                if (!Stage(voter))
                    return false;
            }

            return true;
        }

        private bool HasSpread(ImmutableArray<string> voters)
        {
            if (voters.Length != _budget.ReplicaCount)
                return false;

            var counts = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            foreach (var voter in voters)
            {
                var domain = _hosts[voter].Domain;
                counts[domain] = counts.GetValueOrDefault(domain) + 1;
                if (_budget.ReplicaCount - counts[domain] < _budget.MinimumSurvivors)
                    return false;
            }

            return counts.Count >= _budget.MinimumDomains;
        }

        private bool Include(CatalogGroupPlacement placement, Guid? proposed, CatalogLearnerPlan? learner, ref int groups)
        {
            if (proposed != null && (placement.Plan.OperationId == proposed || placement.Learner?.Plan.OperationId == proposed))
                return false;

            if (placement.Plan.GroupId == Guid.AllBitsSet || placement.Plan.Voters.Length != _budget.ReplicaCount)
                return false;

            // A tombstone or a new configuration removes authority, not the physical copy.
            // Retain every former replica until the catalog has explicit cleanup evidence.
            var retired = RangeGroupLifecycle.IsRetired(_state, placement.Plan.GroupId);
            foreach (var previous in placement.PriorLearners)
            {
                if (previous.Plan.OperationId == proposed || !Retain(previous.Plan.ReplacedNodeId))
                    return false;
            }

            // Include unready groups and draining groups until the terminal retirement proof.
            return (placement.Learner is not { Promotion: not null } promoted || Retain(promoted.Plan.ReplacedNodeId)) && (retired || ++groups <= _budget.GroupLimit) &&
                   IncludeVoters(placement, retired) && (retired ? placement.Learner is not { Promotion: null } : IncludeLearner(placement, learner));
        }

        private bool IncludeLearner(CatalogGroupPlacement placement, CatalogLearnerPlan? learner)
        {
            var pending = placement.Learner is { Promotion: null } assignment ? assignment.Plan : ProposedLearner(placement, learner);
            if (pending == null)
                return true;

            // The old voter remains charged throughout learner catch-up and joint consensus.
            var replacement = placement.EffectiveVoters.Replace(pending.ReplacedNodeId, pending.CandidateNodeId, StringComparer.Ordinal);

            // Any current voter can send the snapshot after an election. The learner also needs a staging copy.
            return Charge(pending.CandidateNodeId, false) && HasSpread(replacement) && ReserveCatchUp(pending) && ReservePreferred(placement, replacement);
        }

        private bool ReservePreferred(CatalogGroupPlacement placement, ImmutableArray<string> replacement)
        {
            var preferred = replacement.Contains(placement.Plan.PreferredLeader, StringComparer.Ordinal) ? placement.Plan.PreferredLeader : replacement[0];
            return string.Equals(placement.PreferredVoter, preferred, StringComparison.Ordinal) || ReserveLeadership(preferred);
        }

        private bool IncludeVoters(CatalogGroupPlacement placement, bool retired)
        {
            foreach (var voter in placement.EffectiveVoters)
            {
                if (retired ? !Retain(voter) : !Charge(voter, string.Equals(voter, placement.PreferredVoter, StringComparison.Ordinal)))
                    return false;
            }

            return HasSpread(placement.EffectiveVoters);
        }

        private bool ReserveCatchUp(CatalogLearnerPlan pending) => !_admission || (Copy(pending.GroupId) && Stage(pending.CandidateNodeId));

        private bool ReserveCopies(ReadOnlySpan<(Guid Source, Guid Target)> pendingCopies)
        {
            // Never block recovery of an existing decision. For new work reserve the source export and
            // target staging separately, even on a shared voter, until the catalog records cleanup.
            if (_state.Ranges is { } ranges)
            {
                foreach (var item in ranges.Metadata.Decisions)
                {
                    if (item is { Released: 0, Change.IsTransfer: true } && (!Copy(item.Change.Parents[0].Owner) || !Copy(item.Change.Successors[0].Owner) || !Spool()))
                        return false;
                }
            }

            foreach (var (source, target) in pendingCopies)
            {
                if (source == target || !Copy(source) || !Copy(target) || !Spool())
                    return false;
            }

            return true;
        }

        private bool ReserveLeadership(string node)
        {
            _leaders[node] = _leaders.GetValueOrDefault(node) + 1;
            return _leaders[node] <= _hosts[node].LeaderLimit;
        }

        private bool Retain(string node)
        {
            if (_state.Membership?.IsRetired(node) == true)
                return true;
            if (!_hosts.TryGetValue(node, out var host) || _state.Membership?.FindNode(node)?.Incarnation != host.Incarnation)
                return false;

            _retained[node] = _retained.GetValueOrDefault(node) + 1;
            return host.Fits(_replicas.GetValueOrDefault(node), _retained[node], _copies.GetValueOrDefault(node), _admission);
        }

        private bool Spool()
        {
            if (_state.Membership == null)
                return false;
            foreach (var node in _state.Membership.Admissions)
            {
                var voter = node.Node.NodeId;
                if (_state.Membership.IsRetired(voter) || !(_state.MetadataVoting?.CanVote(voter) ?? node.OperationId == Guid.Empty))
                    continue;
                if (!Retain(voter) || !_hosts[voter].Fits(_replicas.GetValueOrDefault(voter), _retained[voter], _copies.GetValueOrDefault(voter), true))
                    return false;
            }

            return true;
        }

        private bool Stage(string node)
        {
            _copies[node] = _copies.GetValueOrDefault(node) + 1;
            return _hosts[node].Fits(_replicas[node], _retained.GetValueOrDefault(node), _copies[node], true);
        }
    }
}
