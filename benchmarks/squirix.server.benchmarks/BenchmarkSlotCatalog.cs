using System;
using System.Collections.Immutable;
using System.Globalization;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>Builds a committed, ready placement outside measured operations.</summary>
internal sealed class BenchmarkSlotCatalog : INodeLocator
{
    private readonly CatalogCheckpoint _checkpoint;

    internal BenchmarkSlotCatalog(bool five)
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, new Guid(100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), [Node(1), Node(2), Node(3)])
        {
            DataMembers = five ? [Node(4), Node(5)] : default,
        };
        Manifest = manifest;
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var directory = new CatalogGroupDirectory([], membership, 1);
        var owners = ImmutableArray.CreateBuilder<Guid>(manifest.DataReplicaCount);
        ulong revision = 1;
        foreach (var plan in CatalogInitialPlacement.CreatePlans(manifest))
        {
            directory = directory.Declare(plan, membership, ++revision)
                .MarkReady(new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), membership, ++revision);
            owners.Add(plan.GroupId);
        }

        var slots = ThrowHelper.Required(directory.CreateInitialMap(owners.MoveToImmutable(), ++revision), "Benchmark placement is incomplete.");
        _checkpoint = new CatalogCheckpoint(manifest.ClusterId, revision, slots, membership) { Groups = directory };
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
