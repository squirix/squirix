using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>A nonvoting learner assignment at a committed catalog index.</summary>
/// <param name="Plan">The authorized candidate and replacement target.</param>
/// <param name="Revision">The committed catalog index authorizing the assignment.</param>
/// <param name="Proof">The published catch-up barrier, once observed.</param>
/// <param name="ProofRevision">The metadata index committing the barrier.</param>
/// <param name="Promotion">The committed final configuration, once observed.</param>
/// <param name="PromotionRevision">The catalog index publishing the final configuration.</param>
[Immutable]
internal sealed record CatalogLearnerAssignment(
    CatalogLearnerPlan Plan,
    ulong Revision,
    CatalogLearnerProof? Proof = null,
    ulong ProofRevision = 0,
    CatalogLearnerPromotion? Promotion = null,
    ulong PromotionRevision = 0)
{
    internal bool AdvancesTo(CatalogLearnerAssignment? next, ulong previousRevision) => next != null && Plan == next.Plan && Revision == next.Revision &&
                                                                                        (Proof == null
                                                                                            ? next.Proof == null || next.ProofRevision > previousRevision
                                                                                            : Proof == next.Proof && ProofRevision == next.ProofRevision) &&
                                                                                        (Promotion == null
                                                                                            ? next.Promotion == null || next.PromotionRevision > previousRevision
                                                                                            : Promotion == next.Promotion && PromotionRevision == next.PromotionRevision);

    internal bool IsValid(CatalogGroupPlan group, ulong boundary, CatalogMembership membership, ulong revision) =>
        Plan != null && Revision > boundary && Revision <= revision &&
        Plan.Matches(group, membership) &&
        (Proof == null ? ProofRevision == 0 : ProofRevision > Revision && ProofRevision <= revision && Proof.Matches(Plan)) &&
        (Promotion == null ? PromotionRevision == 0 : PromotionRevision > ProofRevision && PromotionRevision <= revision && Promotion.Matches(this));
}
