using System;
using System.Collections.Immutable;
using System.Globalization;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;

namespace Squirix.Server.Benchmarks;

/// <summary>Builds a committed, ready placement outside measured operations.</summary>
internal sealed class BenchmarkRangeCatalog : INodeLocator
{
    private readonly CatalogCheckpoint _checkpoint;

    internal BenchmarkRangeCatalog(bool five)
    {
        var manifest = RangeHostingManifest.Create(new Guid(100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            [Node(1), Node(2), Node(3)], initialGroups: five ? 5 : 3, dataMembers: five ? [Node(4), Node(5)] : default);
        Manifest = manifest;
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var directory = new CatalogGroupDirectory([], membership, 1);
        var plans = RangeGroupAdmission.Initial(manifest);
        var owners = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        var ids = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        ulong revision = 1;
        foreach (var plan in plans)
        {
            directory = directory.Declare(plan, membership, ++revision)
                .MarkReady(new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), membership, ++revision);
            ids.Add(RangeGroupAllocation.InitialRangeId(manifest.ClusterId, owners.Count));
            owners.Add(plan.GroupId);
        }

        var state = new CatalogCheckpoint(manifest.ClusterId, revision, null, membership)
        {
            Groups = directory,
            Ranges = new RangeCatalogState(0, [], new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])
            {
                Budget = manifest.PlacementBudget,
                NamespaceQuota = RangeNamespaceQuota.From(manifest),
            }),
        };
        var initial = new RangeCatalogCommand(RangeCatalogAction.Initial, revision, Owners: owners.MoveToImmutable(), Ids: ids.MoveToImmutable());
        _checkpoint = RangeDecisionLedger.Apply(state, initial, revision + 1, 1);
        _checkpoint.Validate();
        Replicas = new CatalogReplicaLocator(manifest, () => _checkpoint);
        Group = GetOwner("cache", "bench-key");
    }

    internal GenesisManifest Manifest { get; }

    internal string Group { get; }

    internal CatalogReplicaLocator Replicas { get; }

    public string GetOwner(string cacheName, string key) => CatalogOwnerLocator.ResolveOwner(_checkpoint, cacheName, key);

    private static CatalogNodeIdentity Node(int index)
    {
        var name = "node-" + index.ToString(CultureInfo.InvariantCulture);
        return new CatalogNodeIdentity(name, new Guid(index, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), new Uri($"https://{name}:5001"), new Uri($"https://{name}:6001"), new Uri($"rediss://{name}:7001"));
    }
}
