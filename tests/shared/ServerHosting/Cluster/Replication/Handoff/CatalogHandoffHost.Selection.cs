using System;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static RangeRoute IndependentRoute(RangeCatalogState map, Guid source, Guid target)
    {
        foreach (var route in map.Routes)
        {
            if (route.Owner != source && route.Owner != target)
                return route;
        }

        throw new InvalidOperationException("No independent range owner was found.");
    }

    private static RangeDecision UniqueDecision(RangeCatalogState map, RangeChange change)
    {
        RangeDecision? match = null;
        foreach (var decision in map.Metadata.Decisions)
        {
            if (!decision.Change.SameAs(change))
                continue;

            if (match != null)
                throw new InvalidOperationException("Multiple decisions matched the same range change.");

            match = decision;
        }

        return match ?? MissingDecision();
    }

    private static RangeDecision MissingDecision() => throw new InvalidOperationException("The range change has no decision.");
}
