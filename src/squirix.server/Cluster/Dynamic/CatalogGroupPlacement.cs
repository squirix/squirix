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
}
