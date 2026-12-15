using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Records an operator-authorized metadata learner and the barriers for its voter replacement.</summary>
internal static class CatalogMetadataLearners
{
    internal static CatalogLearnerAssignment? Pending(ImmutableArray<CatalogLearnerAssignment> learners) =>
        !learners.IsDefaultOrEmpty && learners[^1].Promotion == null ? learners[^1] : null;

    internal static bool CanAssign(CatalogCheckpoint state, CatalogLearnerPlan plan, GenesisManifest manifest)
    {
        var previous = state.MetadataLearners;
        var active = state.MetadataVoting;
        var candidateIsVoter = active?.CanVote(plan.CandidateNodeId) ?? manifest.IsVoter(plan.CandidateNodeId);
        var victimIsVoter = active?.CanVote(plan.ReplacedNodeId) ?? manifest.IsVoter(plan.ReplacedNodeId);
        if (previous.IsDefault || Pending(previous) != null || plan.OperationId == Guid.Empty || plan.GroupId != state.ClusterId ||
            string.IsNullOrEmpty(plan.CandidateNodeId) || state.Membership?.Contains(plan.CandidateNodeId) != true || !victimIsVoter || candidateIsVoter)
            return false;

        foreach (var assignment in previous)
        {
            // A retired metadata log cannot be reattached to the same admitted identity.
            if (assignment.Plan.OperationId == plan.OperationId ||
                string.Equals(assignment.Plan.ReplacedNodeId, plan.CandidateNodeId, StringComparison.Ordinal) ||
                string.Equals(assignment.Plan.ReplacedNodeId, plan.ReplacedNodeId, StringComparison.Ordinal))
                return false;
        }

        return true;
    }

    internal static CatalogCheckpoint Assign(CatalogCheckpoint state, CatalogLearnerPlan plan, GenesisManifest manifest, ulong index) =>
        CanAssign(state, plan, manifest) ? state with { MetadataLearners = state.MetadataLearners.Add(new CatalogLearnerAssignment(plan, index)) } : state;

    internal static CatalogCheckpoint RecordProof(CatalogCheckpoint state, CatalogLearnerProof proof, ulong index)
    {
        var history = state.MetadataLearners;
        if (Pending(history) is { Proof: null } learner && proof.Matches(learner.Plan) && proof.CommitIndex >= learner.Revision && proof.CommitIndex < index)
        {
            var proved = learner with { Proof = proof, ProofRevision = index };
            return state with { MetadataLearners = history.SetItem(history.Length - 1, proved) };
        }

        return state;
    }

    internal static CatalogCheckpoint Complete(CatalogCheckpoint state, CatalogLearnerAssignment learner, ulong index, ulong term)
    {
        var promotion = new CatalogLearnerPromotion(state.ClusterId, learner.Plan.OperationId, index, term);
        if (!promotion.Matches(learner) || index <= learner.ProofRevision)
            throw new InvalidDataException("A finalized metadata replacement lacks a committed learner barrier.");

        var learners = state.MetadataLearners;
        return state with { MetadataLearners = learners.SetItem(learners.Length - 1, learner with { Promotion = promotion, PromotionRevision = index }) };
    }

    internal static void Validate(CatalogCheckpoint checkpoint)
    {
        var history = checkpoint.MetadataLearners;
        if (history.IsDefault)
            throw new InvalidDataException("Catalog checkpoint metadata replacement history is missing.");
        if (history.IsEmpty)
            return;

        var seen = new HashSet<Guid>();
        var retired = new HashSet<string>(StringComparer.Ordinal);
        var previous = 0UL;
        var members = checkpoint.Membership;
        for (var i = 0; i < history.Length; i++)
        {
            var item = history[i];
            if (item?.Plan is not { } plan || members == null || plan.GroupId != checkpoint.ClusterId || plan.OperationId == Guid.Empty ||
                !seen.Add(plan.OperationId) || string.IsNullOrEmpty(plan.CandidateNodeId) || string.IsNullOrEmpty(plan.ReplacedNodeId) ||
                !members.Contains(plan.CandidateNodeId) || !members.Contains(plan.ReplacedNodeId) ||
                retired.Contains(plan.CandidateNodeId) || retired.Contains(plan.ReplacedNodeId) ||
                string.Equals(plan.CandidateNodeId, plan.ReplacedNodeId, StringComparison.Ordinal) ||
                item.Revision <= previous || item.Revision > checkpoint.Revision || !ValidProgress(item, checkpoint.Revision) ||
                (i < history.Length - 1 && item.Promotion == null))
                throw new InvalidDataException("Catalog checkpoint metadata replacement history is invalid.");

            if (item.Promotion != null)
                _ = retired.Add(plan.ReplacedNodeId);

            previous = item.PromotionRevision;
        }

        var voters = checkpoint.MetadataVoting?.Voters ?? [];
        foreach (var voter in voters.AsSpan())
        {
            if (retired.Contains(voter))
                throw new InvalidDataException("Catalog checkpoint grants voting rights to a retired metadata identity.");
        }
    }

    internal static void ValidateSuccessor(CatalogCheckpoint current, CatalogCheckpoint next)
    {
        var original = current.MetadataLearners;
        if (original.IsDefault)
            throw new InvalidDataException("Catalog checkpoint metadata replacement history is missing.");

        Validate(next);
        var candidate = next.MetadataLearners;
        if (candidate.Length < original.Length)
            throw new InvalidDataException("Catalog checkpoint discarded a metadata replacement.");

        for (var i = 0; i < original.Length; i++)
        {
            if (!original[i].AdvancesTo(candidate[i], current.Revision))
                throw new InvalidDataException("Catalog checkpoint rewrote a metadata replacement.");
        }

        for (var i = original.Length; i < candidate.Length; i++)
        {
            if (candidate[i].Revision <= current.Revision)
                throw new InvalidDataException("Catalog checkpoint introduced an earlier metadata replacement.");
        }
    }

    private static bool ValidProgress(CatalogLearnerAssignment item, ulong revision) =>
        (item.Proof == null
            ? item.ProofRevision == 0
            : item.ProofRevision > item.Revision && item.ProofRevision <= revision && item.Proof.Matches(item.Plan) &&
              item.Proof.CommitIndex >= item.Revision && item.Proof.CommitIndex < item.ProofRevision) &&
        (item.Promotion == null
            ? item.PromotionRevision == 0
            : item.Promotion.Matches(item) && item.PromotionRevision == item.Promotion.ConfigurationIndex &&
              item.PromotionRevision > item.ProofRevision && item.PromotionRevision <= revision);
}
