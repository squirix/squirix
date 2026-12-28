using System;
using System.Collections.Immutable;
using System.Threading;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Clustering;

/// <summary>Configured admission limits, independent of live resource utilization.</summary>
public sealed class PlacementBudget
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

    /// <summary>Gets the maximum number of data groups.</summary>
    public int MaxDataGroups { get; }

    /// <summary>Gets the required number of failure domains per group.</summary>
    public int MinimumFailureDomains { get; }

    /// <summary>Gets the required surviving replicas after one domain fails.</summary>
    public int MinimumSurvivingReplicas { get; }

    /// <summary>Gets the configured budgets matching active volume identities in node ID order.</summary>
    public ImmutableArray<PlacementHostBudget> Hosts { get; }
}
