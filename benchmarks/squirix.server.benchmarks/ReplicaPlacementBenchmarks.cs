using System;
using BenchmarkDotNet.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>Placement and topology fingerprint hot-path benchmarks.</summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 2, iterationCount: 5)]
public class ReplicaPlacementBenchmarks
{
    private string[] _groupBuffer = [];
    private INodeLocator? _locator;
    private BenchmarkRangeCatalog? _rf3;
    private BenchmarkRangeCatalog? _rf5;

    /// <summary>Computes the canonical five-node catalog digest.</summary>
    /// <returns>Digest length.</returns>
    [Benchmark]
    public int ComputeGenesisDigest() => CatalogGenesisStore.ComputeDigest(ThrowHelper.Required(_rf5, "Benchmark was not initialized.").Manifest).Length;

    /// <summary>Resolves the original owner for a fixed cache key.</summary>
    /// <returns>Storage group identifier.</returns>
    /// <exception cref="InvalidOperationException">Thrown when setup has not run.</exception>
    [Benchmark]
    public string GetOriginalOwner()
    {
        var locator = ThrowHelper.Required(_locator, "Benchmark was not initialized.");
        return locator.GetOwner("cache", "bench-key");
    }

    /// <summary>Resolves an RF=5 replica group without allocating.</summary>
    /// <returns>First voter in the group.</returns>
    /// <exception cref="InvalidOperationException">Thrown when setup has not run.</exception>
    [Benchmark]
    public string GetReplicaGroupRfFive() => WriteCatalogGroup(_rf5, 5);

    /// <summary>Resolves an RF=3 replica group without allocating.</summary>
    /// <returns>First voter in the group.</returns>
    /// <exception cref="InvalidOperationException">Thrown when setup has not run.</exception>
    [Benchmark]
    public string GetReplicaGroupRfThree() => WriteCatalogGroup(_rf3, 3);

    /// <summary>Resolves a key to its storage group and voters at RF=5.</summary>
    /// <returns>First voter in the group.</returns>
    /// <exception cref="InvalidOperationException">Thrown when setup has not run.</exception>
    [Benchmark]
    public string RouteKeyRfFive() => WriteCatalogGroup(_rf5, 5, true);

    /// <summary>Resolves a key to its storage group and voters at RF=3.</summary>
    /// <returns>First voter in the group.</returns>
    /// <exception cref="InvalidOperationException">Thrown when setup has not run.</exception>
    [Benchmark]
    public string RouteKeyRfThree() => WriteCatalogGroup(_rf3, 3, true);

    /// <summary>Builds locators used by ownership and replica-group benchmarks.</summary>
    [GlobalSetup]
    public void Setup()
    {
        _rf3 = new BenchmarkRangeCatalog(false);
        _rf5 = new BenchmarkRangeCatalog(true);
        _locator = _rf3;
        _groupBuffer = new string[PolicyOptions.MaxReplicaCount];
    }

    private string WriteCatalogGroup(BenchmarkRangeCatalog? catalog, int count, bool route = false)
    {
        var placement = ThrowHelper.Required(catalog, "Benchmark was not initialized.");
        var group = route ? placement.GetOwner("cache", "bench-key") : placement.Group;
        placement.Replicas.GetReplicaGroup(group, _groupBuffer.AsSpan(0, count));
        return _groupBuffer[0];
    }
}
