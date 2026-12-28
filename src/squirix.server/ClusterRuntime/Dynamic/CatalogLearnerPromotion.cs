using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Identifies the data group's committed final voting record for a learner assignment.</summary>
/// <param name="GroupId">The affected data group.</param>
/// <param name="OperationId">The authorized replacement operation.</param>
/// <param name="ConfigurationIndex">The final configuration's exact position in the data log.</param>
/// <param name="ConfigurationTerm">The final configuration's term in the data log.</param>
[Immutable]
internal sealed record CatalogLearnerPromotion(Guid GroupId, Guid OperationId, ulong ConfigurationIndex, ulong ConfigurationTerm)
{
    internal bool Matches(CatalogLearnerAssignment learner) => GroupId == learner.Plan.GroupId && OperationId == learner.Plan.OperationId && learner.Proof is { } barrier &&
                                                               ConfigurationIndex > barrier.CommitIndex && ConfigurationTerm >= barrier.LeaderTerm;
}
