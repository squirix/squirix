using System;
using System.Globalization;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;

namespace Squirix.Server.Benchmarks;

/// <summary>Builds a committed, ready placement outside measured operations.</summary>
internal sealed class BenchmarkRangeCatalog : INodeLocator
{
    private readonly CatalogCheckpoint _checkpoint;

    internal BenchmarkRangeCatalog(bool five)
    {
        var manifest = RangeHostingManifest.Create(new Guid(100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), [Node(1), Node(2), Node(3)], five ? 5 : 3, five ? [Node(4), Node(5)] : default);
        Manifest = manifest;
        _checkpoint = RangeHostingManifest.CreateReady(manifest);
        Replicas = new CatalogReplicaLocator(manifest, () => _checkpoint);
        Group = GetOwner("cache", "bench-key");
    }

    internal string Group { get; }

    internal GenesisManifest Manifest { get; }

    internal CatalogReplicaLocator Replicas { get; }

    public string GetOwner(string cacheName, string key) => CatalogOwnerLocator.ResolveOwner(_checkpoint, cacheName, key);

    private static CatalogNodeIdentity Node(int index)
    {
        var name = "node-" + index.ToString(CultureInfo.InvariantCulture);
        return new CatalogNodeIdentity(
            name,
            new Guid(index, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            new Uri($"https://{name}:5001"),
            new Uri($"https://{name}:6001"),
            new Uri($"rediss://{name}:7001"));
    }
}
