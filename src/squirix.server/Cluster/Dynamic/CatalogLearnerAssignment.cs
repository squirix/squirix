using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A nonvoting learner assignment at a committed catalog index.</summary>
/// <param name="Plan">The authorized candidate and replacement target.</param>
/// <param name="Revision">The committed catalog index authorizing the assignment.</param>
/// <param name="Proof">The published catch-up barrier, once observed.</param>
/// <param name="ProofRevision">The metadata index committing the barrier.</param>
[Immutable]
internal sealed record CatalogLearnerAssignment(CatalogLearnerPlan Plan, ulong Revision, CatalogLearnerProof? Proof = null, ulong ProofRevision = 0)
{
    internal bool IsValid(CatalogGroupPlacement placement, CatalogMembership membership, ulong revision) =>
        Plan != null && placement.Proof != null && Revision > placement.ReadyRevision && Revision <= revision &&
        Plan.Matches(placement.Plan, membership) &&
        (Proof == null ? ProofRevision == 0 : ProofRevision > Revision && ProofRevision <= revision && Proof.Matches(Plan));

    internal bool AdvancesTo(CatalogLearnerAssignment? next, ulong previousRevision) =>
        next != null && Plan == next.Plan && Revision == next.Revision &&
        (Proof == null ? next.Proof == null || next.ProofRevision > previousRevision : Proof == next.Proof && ProofRevision == next.ProofRevision);
}
