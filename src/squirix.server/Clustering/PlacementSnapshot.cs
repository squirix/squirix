using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PlacementSnapshot
{
    internal PlacementSnapshot(CatalogCheckpoint state, CatalogMembership members, CancellationToken token)
    {
        var metadata = state.Ranges!.Metadata;
        Policy = new PlacementPolicy(state, "Unknown");
        Budget = metadata.Budget is { } budget ? new PlacementBudget(budget, members, token) : null;
        PendingPlan = metadata.Placement.Pending is { } plan ? new PlacementPlan(plan, metadata.Placement.AcceptedAt) : null;
    }
}
