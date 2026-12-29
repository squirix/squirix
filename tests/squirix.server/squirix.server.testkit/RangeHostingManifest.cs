using System;
using System.Collections.Immutable;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.TestKit;

/// <summary>Independent host envelopes for deterministic RF3 and RF5 integration fixtures.</summary>
internal static class RangeHostingManifest
{
    internal static HandoffBoundary Boundary(UInt128 end, string cache = "cache")
    {
        for (var i = 33; i < 127; i++)
        {
            byte[] key = [byte.CreateChecked(i)];
            if (RangePartitioner.HashUtf8(key) < end)
                return HandoffBoundary.FromKey(cache, key);
        }

        throw new InvalidOperationException("No fixture key in the first range.");
    }

    internal static GenesisManifest Create(
        Guid cluster,
        ImmutableArray<CatalogNodeIdentity> voters,
        int initialGroups = 3,
        ImmutableArray<CatalogNodeIdentity> dataMembers = default,
        int? capacity = null)
    {
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, cluster, voters)
        {
            DataMembers = dataMembers,
            InitialGroups = initialGroups,
            NamespaceCapacity = capacity,
        };
        var rf = manifest.DataReplicaCount;
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>(rf);
        foreach (var member in manifest.Members)
        {
            hosts.Add(
                new RangePlacementBudgetHost(
                    member.NodeId,
                    member.Incarnation,
                    member.NodeId,
                    member.NodeId,
                    true,
                    64,
                    32,
                    new RangePlacementResources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                    default,
                    new RangePlacementResources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000)));
        }

        return manifest with { PlacementBudget = new RangePlacementBudget(1, rf, 256, rf, (rf / 2) + 1, hosts.MoveToImmutable()) };
    }

    internal static CatalogCheckpoint CreateReady(GenesisManifest manifest)
    {
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var directory = new CatalogGroupDirectory([], membership, 1);
        var plans = RangeGroupAdmission.Initial(manifest);
        var owners = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        var ids = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        ulong revision = 1;
        foreach (var plan in plans)
        {
            directory = directory.Declare(plan, membership, ++revision).MarkReady(new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), membership, ++revision);
            ids.Add(RangeGroupAllocation.InitialRangeId(manifest.ClusterId, owners.Count));
            owners.Add(plan.GroupId);
        }

        var state = new CatalogCheckpoint(manifest.ClusterId, revision, membership)
        {
            Groups = directory,
            Ranges = new RangeCatalogState(
                0,
                [],
                new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])
                {
                    Budget = manifest.PlacementBudget,
                    NamespaceQuota = RangeNamespaceQuota.From(manifest),
                }),
        };
        var initial = new RangeCatalogCommand(RangeCatalogAction.Initial, revision, Owners: owners.MoveToImmutable(), Ids: ids.MoveToImmutable());
        var checkpoint = RangeDecisionLedger.Apply(state, initial, revision + 1, 1);
        checkpoint.Validate();
        return checkpoint;
    }
}
