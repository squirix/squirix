using System;
using System.Collections.Immutable;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A committed group authorization and its optional readiness evidence.</summary>
/// <param name="Plan">The chosen identity and initial voter set.</param>
/// <param name="DeclaringRevision">The catalog index authorizing creation.</param>
/// <param name="Proof">The committed evidence of readiness.</param>
/// <param name="ReadyRevision">The catalog index making the group eligible for slots.</param>
/// <param name="Learner">The authorized learner, if a replacement is underway.</param>
[Immutable]
internal sealed record CatalogGroupPlacement(CatalogGroupPlan Plan, ulong DeclaringRevision, CatalogGroupProof? Proof, ulong ReadyRevision, CatalogLearnerAssignment? Learner = null)
{
    internal string StorageId { get; } = Plan.StorageId;

    internal ImmutableArray<string> EffectiveVoters =>
        Learner is { Promotion: not null } assignment
            ? Plan.Voters.SetItem(Plan.Voters.IndexOf(assignment.Plan.ReplacedNodeId, 0, Plan.Voters.Length, StringComparer.Ordinal), assignment.Plan.CandidateNodeId)
            : Plan.Voters;

    internal string PreferredVoter => IsAssigned(Plan.PreferredLeader) ? Plan.PreferredLeader : EffectiveVoters[0];

    internal bool IsAssigned(string nodeId) =>
        Learner is not { } learner
            ? Plan.Voters.AsSpan().Contains(nodeId)
            : string.Equals(learner.Plan.CandidateNodeId, nodeId, StringComparison.Ordinal) ||
              ((learner.Promotion == null || !string.Equals(learner.Plan.ReplacedNodeId, nodeId, StringComparison.Ordinal)) &&
               Plan.Voters.AsSpan().Contains(nodeId));
}
