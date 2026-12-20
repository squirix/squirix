using System;
using System.Collections.Immutable;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Independent host envelopes for deterministic RF3 and RF5 integration fixtures.</summary>
internal static class RangeHostingManifest
{
    internal static GenesisManifest Create(Guid cluster, ImmutableArray<CatalogNodeIdentity> voters, int initialGroups = 3,
        ImmutableArray<CatalogNodeIdentity> dataMembers = default, int? capacity = null)
    {
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, cluster, voters)
        {
            DataMembers = dataMembers,
            InitialGroups = initialGroups,
            NamespaceCapacity = capacity,
        };
        int rf = manifest.DataReplicaCount;
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>(rf);
        foreach (var member in manifest.Members)
        {
            hosts.Add(new RangePlacementBudgetHost(member.NodeId, member.Incarnation, member.NodeId, member.NodeId,
                true, 64, 32, new(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                default, new(64L << 20, 512L << 20, 1000000, 8L << 20, 1000)));
        }

        return manifest with { PlacementBudget = new RangePlacementBudget(1, rf, 256, rf, (rf / 2) + 1, hosts.MoveToImmutable()) };
    }
}
