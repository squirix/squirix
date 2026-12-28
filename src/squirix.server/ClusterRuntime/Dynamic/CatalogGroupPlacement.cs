using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>A committed group authorization and its optional readiness evidence.</summary>
/// <param name="Plan">The chosen identity and initial voter set.</param>
/// <param name="DeclaringRevision">The catalog index authorizing creation.</param>
/// <param name="Proof">The committed evidence of readiness.</param>
/// <param name="ReadyRevision">The catalog index making the group eligible for slots.</param>
/// <param name="Learner">The authorized learner, if a replacement is underway.</param>
[Immutable]
internal sealed record CatalogGroupPlacement(
    CatalogGroupPlan Plan,
    ulong DeclaringRevision,
    CatalogGroupProof? Proof,
    ulong ReadyRevision,
    CatalogLearnerAssignment? Learner = null)
{
    internal CatalogGroupPlan EffectivePlan => Plan with { Voters = EffectiveVoters, PreferredLeader = PreferredVoter };

    internal CatalogLearnerPromotion? EffectivePromotion => Learner?.Promotion ?? (PriorLearners.IsEmpty ? null : PriorLearners[^1].Promotion);

    internal ImmutableArray<string> EffectiveVoters
    {
        get
        {
            var voters = Plan.Voters;
            foreach (var previous in PriorLearners)
                voters = voters.Replace(previous.Plan.ReplacedNodeId, previous.Plan.CandidateNodeId, StringComparer.Ordinal);

            return Learner is { Promotion: not null } assignment ? voters.Replace(assignment.Plan.ReplacedNodeId, assignment.Plan.CandidateNodeId, StringComparer.Ordinal) : voters;
        }
    }

    internal string PreferredVoter => EffectiveVoters.AsSpan().Contains(Plan.PreferredLeader) ? Plan.PreferredLeader : EffectiveVoters[0];

    [JsonInclude]
    internal ImmutableArray<CatalogLearnerAssignment> PriorLearners { get; init; } = [];

    internal string StorageId { get; } = Plan.StorageId;

    internal bool AcceptsProof(CatalogLearnerProof proof) =>
        EffectivePromotion is not { } previous || (proof.CommitIndex >= previous.ConfigurationIndex && proof.LeaderTerm >= previous.ConfigurationTerm);

    internal bool CanAssign(CatalogLearnerPlan learner, CatalogMembership membership)
    {
        if (Proof == null || Learner is { Promotion: null } || !learner.Matches(EffectivePlan, membership) || membership.IsRetired(learner.CandidateNodeId))
            return false;

        // A removed identity still owns its old journal and ballot history. Only a fresh
        // admitted identity may acquire a new learner assignment for the same group.
        foreach (var previous in PriorLearners)
        {
            if (string.Equals(previous.Plan.ReplacedNodeId, learner.CandidateNodeId, StringComparison.Ordinal))
                return false;
        }

        return !string.Equals(Learner?.Plan.ReplacedNodeId, learner.CandidateNodeId, StringComparison.Ordinal);
    }

    internal bool IsAssigned(string nodeId) => EffectiveVoters.AsSpan().Contains(nodeId) ||
                                               (Learner is { Promotion: null } learner && string.Equals(learner.Plan.CandidateNodeId, nodeId, StringComparison.Ordinal));

    internal bool RetainsHistory(CatalogGroupPlacement next, ulong previousRevision)
    {
        var count = PriorLearners.Length;
        if (next.PriorLearners.Length < count || !PriorLearners.AsSpan().SequenceEqual(next.PriorLearners.AsSpan(0, count)))
            return false;

        var continuation = next.PriorLearners.Length == count ? next.Learner : next.PriorLearners[count];
        if (Learner == null)
            return continuation == null || continuation.Revision > previousRevision;

        if (!Learner.AdvancesTo(continuation, previousRevision))
            return false;
        if (next.PriorLearners.Length == count)
            return true;

        var following = next.PriorLearners.Length == count + 1 ? next.Learner : next.PriorLearners[count + 1];
        return following != null && following.Revision > previousRevision;
    }

    internal bool ValidHistory(CatalogMembership membership, ulong revision)
    {
        if (PriorLearners.IsDefault || (Learner == null && !PriorLearners.IsEmpty))
            return false;

        var plan = Plan;
        HashSet<string>? retired = null;
        var boundary = ReadyRevision;
        CatalogLearnerPromotion? last = null;
        for (var i = 0; i <= PriorLearners.Length; i++)
        {
            var current = i < PriorLearners.Length ? PriorLearners[i] : Learner;
            if (current == null)
                return i == PriorLearners.Length;

            if (Proof == null || !current.IsValid(plan, boundary, membership, revision) || retired?.Contains(current.Plan.CandidateNodeId) == true ||
                !FollowsPromotion(current, last))
                return false;

            if (i == PriorLearners.Length)
                return true;

            if (current.Promotion == null)
                return false;
            retired ??= new HashSet<string>(PriorLearners.Length, StringComparer.Ordinal);
            _ = retired.Add(current.Plan.ReplacedNodeId);
            plan = plan with { Voters = plan.Voters.Replace(current.Plan.ReplacedNodeId, current.Plan.CandidateNodeId, StringComparer.Ordinal) };
            boundary = current.PromotionRevision;
            last = current.Promotion;
        }

        return true;
    }

    private static bool FollowsPromotion(CatalogLearnerAssignment current, CatalogLearnerPromotion? last) => last == null || current.Proof is not { } proof ||
                                                                                                             (proof.CommitIndex >= last.ConfigurationIndex &&
                                                                                                              proof.LeaderTerm >= last.ConfigurationTerm);
}
