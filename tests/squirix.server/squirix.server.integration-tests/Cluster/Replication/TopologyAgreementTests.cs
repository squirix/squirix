using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Testing;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Legacy markers prevent reuse across startup configurations. Unmarked replica storage can reopen.</summary>
public sealed class TopologyAgreementTests : NodeIntegrationTestBase
{
    private const string Unsupported = "Legacy topology stamp found. Use a fresh volume.";

    /// <summary>Changing the startup configuration cannot authorize a legacy volume.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LegacyVolumeRejectsFailoverSwitchFlip(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { ReplicaCount = 3, UsePersistence = true, ExtraScope = "topology-switches" };

        await using var cluster = await StartClusterAsync("n1", "n2", "n3", options, cancellationToken);
        var marker = Path.Join(cluster["n1"].DataDir, "topology.stamp");
        await cluster.StopNodeAsync("n1");
        await File.WriteAllBytesAsync(marker, [], cancellationToken);

        var opt = new IntegrationStartOptions
        {
            ReplicaCount = 3,
            UsePersistence = true,
            CleanTestDir = false,
            ExtraScope = "topology-switches",
            AutomaticFailoverEnabled = true,
            QuorumReadsEnabled = true,
        };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("n1", opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo(Unsupported);
        _ = await Assert.That(File.Exists(marker)).IsTrue();
    }

    /// <summary>Changing the startup configuration cannot authorize a legacy volume.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LegacyVolumeRejectsGenerationChange(CancellationToken cancellationToken)
    {
        var uriA = GetNextHttpUri();
        var uriB = GetNextHttpUri();
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "topology-generation" };

        await using var cluster = await StartClusterAsync([new ClusterNode("n1", uriA), new ClusterNode("n2", uriB)], options, cancellationToken);
        var marker = Path.Join(cluster["n1"].DataDir, "topology.stamp");
        await cluster.StopNodeAsync("n1");
        await File.WriteAllBytesAsync(marker, [], cancellationToken);

        var opt = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-generation", ConfigurationGeneration = 2 };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("n1", opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo(Unsupported);
        _ = await Assert.That(File.Exists(marker)).IsTrue();
    }

    /// <summary>Changing the startup configuration cannot authorize a legacy volume.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LegacyVolumeRejectsPeerChange(CancellationToken cancellationToken)
    {
        var uriA = GetNextHttpUri();
        var uriB = GetNextHttpUri();
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "topology-peers" };

        await using var cluster = await StartClusterAsync([new ClusterNode("n1", uriA), new ClusterNode("n2", uriB)], options, cancellationToken);
        var marker = Path.Join(cluster["n1"].DataDir, "topology.stamp");
        await cluster.StopNodeAsync("n1");
        await File.WriteAllBytesAsync(marker, [], cancellationToken);

        // Same listen URIs with a renamed second peer: only the remaining fingerprint inputs change.
        ClusterNode[] changed = [new("n1", uriA), new("n3", uriB)];
        var opt = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-peers" };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync(new ClusterNode("n1", uriA), changed, opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo(Unsupported);
        _ = await Assert.That(File.Exists(marker)).IsTrue();
    }

    /// <summary>A refused restart surfaces the topology error and leaves a torn journal segment untouched, because the stamp is checked before the journal opens.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RefusedRestartLeavesTornSegmentUntouched(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "topology-torn-segment" };

        await using var cluster = await StartClusterAsync([new ClusterNode("n1", GetNextHttpUri()), new ClusterNode("n2", GetNextHttpUri())], options, cancellationToken);
        var dataDir = cluster["n1"].DataDir;
        var marker = Path.Join(cluster["n1"].DataDir, "topology.stamp");
        await cluster.StopNodeAsync("n1");
        await File.WriteAllBytesAsync(marker, [], cancellationToken);
        await JournalSegmentLeaseWait.WaitForReleasedAsync(dataDir, cancellationToken);

        var active = PathKit.Combine(dataDir, $"{FilePrefixes.Journal}{NodeInvariantIndexStrings.FormatD6(1)}{FileExtensions.Journal}");
        WriteTornSegment(active);
        var torn = await File.ReadAllBytesAsync(active, cancellationToken);

        var opt = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-torn-segment", ConfigurationGeneration = 2 };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("n1", opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo(Unsupported);
        _ = await Assert.That(File.Exists(marker)).IsTrue();
        var after = await File.ReadAllBytesAsync(active, cancellationToken);
        _ = await Assert.That(after.AsSpan().SequenceEqual(torn)).IsTrue();
    }

    /// <summary>Changing the startup configuration cannot authorize a legacy volume.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LegacyVolumeRejectsReplicaCountChange(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "topology-replicas" };

        await using var cluster = await StartClusterAsync("n1", "n2", "n3", options, cancellationToken);
        var marker = Path.Join(cluster["n1"].DataDir, "topology.stamp");
        await cluster.StopNodeAsync("n1");
        await File.WriteAllBytesAsync(marker, [], cancellationToken);

        var opt = new IntegrationStartOptions { ReplicaCount = 3, UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-replicas" };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("n1", opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo(Unsupported);
        _ = await Assert.That(File.Exists(marker)).IsTrue();
    }

    /// <summary>A restart with the same activated identity starts and its group logs stay ready.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartMatchingAllowsReadiness(CancellationToken cancellationToken)
    {
        var uriA = GetNextHttpUri();
        var uriB = GetNextHttpUri();
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "topology-restart" };

        await using var cluster = await StartClusterAsync([new ClusterNode("n1", uriA), new ClusterNode("n2", uriB)], options, cancellationToken);
        await cluster.StopNodeAsync("n1");

        var restarted = await cluster.StartNodeAsync(
            "n1",
            new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-restart" },
            cancellationToken);
        var registry = restarted.GetRequiredService<ReplicaGroupRegistry>();

        _ = await Assert.That(registry.TryGetLog("n1", out var log)).IsTrue();
        var status = await log!.GetStatusAsync(cancellationToken);
        _ = await Assert.That(status.Readiness).IsEqualTo(FollowerLogReadiness.Ready);
    }

    /// <summary>An RF=1 data directory with journal state is refused as RF=2 because that migration is unsupported.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RfOneDataRejectedAsRfTwo(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { UsePersistence = true, ExtraScope = "topology-rf1-data" };
        await using (var single = await StartClusterAsync("n1", options, cancellationToken))
        {
            var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("v") };
            await GetCache(single["n1"]).SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(ServerCacheNames.DefaultNamespace, "rf1-key"), entry, cancellationToken);
        }

        await using var cluster = CreateCluster([new ClusterNode("n1", GetNextHttpUri()), new ClusterNode("n2", GetNextHttpUri())]);
        var opt = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-rf1-data" };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("n1", opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo("Cannot adopt standalone journal data into replica storage. Use a fresh volume.");
    }

    /// <summary>A data directory activated as RF=2 is refused as RF=1, whose startup would ignore the replica group logs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RfTwoDataRejectedAsRfOne(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions { ReplicaCount = 2, UsePersistence = true, ExtraScope = "topology-rf2-data" };

        await using var cluster = await StartClusterAsync([new ClusterNode("n1", GetNextHttpUri()), new ClusterNode("n2", GetNextHttpUri())], options, cancellationToken);
        await cluster.StopNodeAsync("n1");

        var opt = new IntegrationStartOptions { UsePersistence = true, CleanTestDir = false, ExtraScope = "topology-rf2-data" };
        var exception = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ITestNodeHost>(
            cluster.StartNodeAsync("n1", opt, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(exception.Message).IsEqualTo("Standalone startup cannot reuse replica group storage. Use a fresh volume.");
    }

    private static void WriteTornSegment(string path)
    {
        Span<byte> segment = stackalloc byte[JournalFraming.FileHeaderSize + 3];
        JournalFraming.WriteFileHeader(segment[..JournalFraming.FileHeaderSize]);
        segment[JournalFraming.FileHeaderSize] = 0x01;
        segment[JournalFraming.FileHeaderSize + 1] = 0x02;
        segment[JournalFraming.FileHeaderSize + 2] = 0x03;
        File.WriteAllBytes(path, segment);
    }
}
