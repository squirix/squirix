using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Evidence of the initial configuration and a commit from a data group's elected term.</summary>
/// <param name="GroupId">The group whose durable log produced the proof.</param>
/// <param name="OperationId">The catalog operation authorizing the initial configuration.</param>
/// <param name="Term">The data group's elected term at observation.</param>
/// <param name="CommitIndex">The verified committed entry from that term.</param>
/// <param name="ConfigurationIndex">The committed initial configuration index.</param>
[Immutable]
internal sealed record CatalogGroupProof(Guid GroupId, Guid OperationId, ulong Term, ulong CommitIndex, ulong ConfigurationIndex)
{
    internal bool Matches(CatalogGroupPlan plan) =>
        OperationId == plan.OperationId && GroupId == plan.GroupId && Term >= 2 && ConfigurationIndex > 0 && CommitIndex >= ConfigurationIndex;
}
