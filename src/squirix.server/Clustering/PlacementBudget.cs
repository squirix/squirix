using System;
using System.Collections.Immutable;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

public sealed partial class PlacementBudget
{
    internal PlacementBudget(RangePlacementBudget budget, CatalogMembership members, CancellationToken token)
    {
        MaxDataGroups = budget.GroupLimit;
        MinimumFailureDomains = budget.MinimumDomains;
        MinimumSurvivingReplicas = budget.MinimumSurvivors;
        var hosts = ImmutableArray.CreateBuilder<PlacementHostBudget>();
        foreach (var host in budget.Hosts)
        {
            token.ThrowIfCancellationRequested();
            if (members.FindNode(host.NodeId)?.Incarnation == host.Incarnation)
                hosts.Add(new PlacementHostBudget(host));
        }

        hosts.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId));
        Hosts = hosts.ToImmutable();
    }
}
