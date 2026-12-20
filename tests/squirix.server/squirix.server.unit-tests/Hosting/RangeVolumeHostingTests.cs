using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises range identity selection before any storage component opens.</summary>
public sealed class RangeVolumeHostingTests
{
    /// <summary>A cold voter resolves its identity beneath the original volume lock without seeds or a manifest.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ResolvesColdVoterAndRejectsSubtreeMount(CancellationToken token)
    {
        using var root = new TempDirectory("range-cold-voter");
        var manifest = Manifest();
        using (var volume = await RangeVolume.OpenAsync(root, manifest.ClusterId, token))
            _ = await new CatalogGenesisStore(volume.DataDirectory).AuthorizeAsync("a", manifest, token);

        var options = new SquirixServerOptions { NodeId = "a", ReplicaCount = 3 };
        var persistence = new PersistenceOptions { DataDir = root };
        var (genesis, joined) = await CatalogHosting.ReadStartupIdentityAsync(options, persistence, token);
        _ = await Assert.That(genesis!.ClusterId).IsEqualTo(manifest.ClusterId);
        _ = await Assert.That(genesis.Version).IsEqualTo(GenesisManifest.RangeVersion);
        _ = await Assert.That(joined).IsNull();
        var subtree = Path.Join(root, RangeVolume.DataName);
        _ = await Assert.That(() => RangeVolume.AcquireLegacyLock(subtree).Dispose()).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeVolume.Acquire(subtree, manifest.ClusterId).Dispose()).Throws<InvalidDataException>();

        var marker = Path.Join(root, RangeVolume.DescriptorName);
        var foreign = RangeVolume.Agreement(Guid.NewGuid());
        await File.WriteAllBytesAsync(marker, foreign, token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(options, persistence, token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(foreign.AsSpan().SequenceEqual(File.ReadAllBytes(marker))).IsTrue();
    }

    /// <summary>Explicit range bootstrap rejects foreign volume contents before creating a descriptor or lock.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ExplicitRangeBootstrapLeavesStaticVolumeUntouched(CancellationToken token)
    {
        using var root = new TempDirectory("range-legacy-voter");
        using var settings = new TempDirectory("range-voter-settings");
        var file = Path.Join(settings, "genesis.json");
        await File.WriteAllBytesAsync(file, JsonSerializer.SerializeToUtf8Bytes(Manifest(), CatalogGenesisJsonContext.Default.GenesisManifest), token);
        var options = new SquirixServerOptions { GenesisManifestPath = file };
        var persistence = new PersistenceOptions { DataDir = root };
        var (manifest, _) = await CatalogHosting.ReadStartupIdentityAsync(options, persistence, token);
        _ = await Assert.That(manifest!.Version).IsEqualTo(GenesisManifest.RangeVersion);
        var ledger = Path.Join(root, Ledger.CurrentFileName);
        byte[] before = [10, 11, 12];
        await File.WriteAllBytesAsync(ledger, before, token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(options, persistence, token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(Directory.GetFileSystemEntries(root).Length).IsEqualTo(1);
        _ = await Assert.That(before.AsSpan().SequenceEqual(File.ReadAllBytes(ledger))).IsTrue();
    }

    private static GenesisManifest Manifest()
    {
        var nodes = new[] { Node("a"), Node("b"), Node("c") };
        return new GenesisManifest(GenesisManifest.RangeVersion, Guid.NewGuid(), [.. nodes])
        {
            InitialGroups = 1,
            PlacementBudget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(nodes[0]), Host(nodes[1]), Host(nodes[2])]),
        };

        static CatalogNodeIdentity Node(string name) => new(name, Guid.NewGuid(),
            new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6000"), new Uri($"rediss://{name}.example:7200"));

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node) =>
            new(node.NodeId, node.Incarnation, node.NodeId, node.NodeId, true, 64, 32,
                new(100, 100, 100, 100, 100), default, new(1, 1, 1, 1, 1));
    }
}
