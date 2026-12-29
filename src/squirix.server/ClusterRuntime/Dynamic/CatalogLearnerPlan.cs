using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Authorizes a nonvoting candidate to catch up to one existing data group.</summary>
/// <param name="OperationId">The stable replacement operation identity.</param>
/// <param name="GroupId">The existing group whose data the candidate will receive.</param>
/// <param name="CandidateNodeId">The admitted node catching up without voting.</param>
/// <param name="ReplacedNodeId">The old voter proposed for replacement after catch-up.</param>
[Immutable]
internal sealed record CatalogLearnerPlan(Guid OperationId, Guid GroupId, string CandidateNodeId, string ReplacedNodeId)
{
    internal bool Matches(CatalogGroupPlan group, CatalogMembership membership) => OperationId != Guid.Empty && GroupId == group.GroupId &&
                                                                                   !string.IsNullOrEmpty(CandidateNodeId) && membership.WasAdmitted(CandidateNodeId) &&
                                                                                   !group.Voters.AsSpan().Contains(CandidateNodeId) &&
                                                                                   group.Voters.AsSpan().Contains(ReplacedNodeId);
}
