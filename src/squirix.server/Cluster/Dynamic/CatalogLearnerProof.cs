using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Records the durable prefix a learner matched while an elected leader served the data group.</summary>
/// <param name="GroupId">The learner's data group.</param>
/// <param name="OperationId">The catalog operation that authorized this learner.</param>
/// <param name="LeaderTerm">The elected term that supplied the matched prefix.</param>
/// <param name="CommitIndex">The committed prefix held by both leader and learner.</param>
[Immutable]
internal sealed record CatalogLearnerProof(Guid GroupId, Guid OperationId, ulong LeaderTerm, ulong CommitIndex)
{
    internal bool Matches(CatalogLearnerPlan plan) =>
        GroupId == plan.GroupId && OperationId == plan.OperationId && LeaderTerm >= 2 && CommitIndex >= 2;
}
