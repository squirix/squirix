using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises range identity selection before any storage component opens.</summary>
public sealed class RangeVolumeHostingTests
{
    /// <summary>Explicit range bootstrap rejects foreign volume contents before creating a descriptor or lock.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task BootstrapPreservesStaticVolume(CancellationToken token)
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
            CatalogHosting.ReadStartupIdentityAsync(options, persistence, token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(Directory.GetFileSystemEntries(root).Length).IsEqualTo(1);
        var actual = await File.ReadAllBytesAsync(ledger, token);
        _ = await Assert.That(before.AsSpan().SequenceEqual(actual)).IsTrue();
    }

    /// <summary>Checks that refuses preview identity on fresh and cold paths.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsPreviewIdentityOnBothPaths(CancellationToken token)
    {
        using var root = new TempDirectory("preview-refusal");
        using var settings = new TempDirectory("preview-settings");
        var path = Path.Join(settings, "genesis.json");
        var preview = new GenesisManifest(1, Guid.NewGuid(), Manifest().Voters);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(preview, CatalogGenesisJsonContext.Default.GenesisManifest);
        await File.WriteAllBytesAsync(path, bytes, token);
        var persistence = new PersistenceOptions { DataDir = root };
        var explicitStart = new SquirixServerOptions { NodeId = "a", ReplicaCount = 3, GenesisManifestPath = path };
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(explicitStart, persistence, token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(Directory.GetFileSystemEntries(root).Length).IsEqualTo(0);

        var file = Path.Join(root, CatalogGenesisStore.GenesisName);
        var voter = preview.Voters[0];
        var saved = new CatalogGenesisFile(voter.NodeId, voter.Incarnation, preview, CatalogGenesisStore.ComputeDigest(preview));
        bytes = JsonSerializer.SerializeToUtf8Bytes(saved, CatalogGenesisJsonContext.Default.CatalogGenesisFile);
        await File.WriteAllBytesAsync(file, bytes, token);
        var restart = new SquirixServerOptions { NodeId = "a", ReplicaCount = 3 };
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(restart, persistence, token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(Directory.GetFileSystemEntries(root).Length).IsEqualTo(1);
        var actual = await File.ReadAllBytesAsync(file, token);
        _ = await Assert.That(bytes.AsSpan().SequenceEqual(actual)).IsTrue();
    }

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
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(subtree, static input => RangeVolume.AcquireLegacyLock(input).Dispose());
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((subtree, manifest), static state => RangeVolume.Acquire(state.subtree, state.manifest.ClusterId).Dispose());

        var marker = Path.Join(root, RangeVolume.DescriptorName);
        var foreign = RangeVolume.Agreement(Guid.NewGuid());
        await File.WriteAllBytesAsync(marker, foreign, token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(options, persistence, token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        var actual = await File.ReadAllBytesAsync(marker, token);
        _ = await Assert.That(foreign.AsSpan().SequenceEqual(actual)).IsTrue();
    }

    /// <summary>Resolve the production v2 worker graph on a fresh volume without binding sockets or starting election timers.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task SamplingSharesTelemetryAndCatalog(CancellationToken token)
    {
        using var root = new TempDirectory("range-telemetry-host");
        using var settings = new TempDirectory("range-telemetry-settings");
        var manifest = Manifest();
        var local = manifest.RequireMember("a") with
        {
            NativeAddress = new Uri("https://127.0.0.1:6000"),
            PeerAddress = new Uri("https://127.0.0.1:5100"),
            RespAddress = new Uri("rediss://127.0.0.1:7200"),
        };
        manifest = manifest with { Voters = manifest.Voters.SetItem(0, local) };
        var topology = new TopologyOptions(new ServerPeer { NodeId = local.NodeId, Uri = local.NativeAddress })
        {
            NodeId = local.NodeId,
            Uri = local.NativeAddress,
            ReplicaCount = manifest.DataReplicaCount,
            ReplicationEnabled = true,
            AutomaticFailoverEnabled = true,
            QuorumReadsEnabled = true,
        };
        var ca = Path.Join(settings, "ca.crt");
        var certificate = Path.Join(settings, "node.pfx");
        await File.WriteAllTextAsync(ca, SharedClusterCertificates.ClusterAuthority.ExportCertificatePem(), token);
        await File.WriteAllBytesAsync(certificate, SharedClusterCertificates.GetNodePfx(local.NodeId), token);
        using var nodeCertificate = SharedClusterCertificates.CreateNodeCertificate(local.NodeId);
        using var trustAnchor = SharedClusterCertificates.CreateTrustAnchor();
        using var material = MtlsCertificate.Create(nodeCertificate, trustAnchor);
        var args = new CompositionArgs
        {
            DynamicGenesis = manifest,
            PersistenceOptions = new PersistenceOptions { DataDir = root },
            MtlsOptions = new MtlsOptions { CaPath = ca, CertPfxPath = certificate, InternalListenPort = local.PeerAddress.Port },
            Certificate = material,
        };
        var services = new NodeServices().Use<IServerLoggerFactory>(NullLoggerFactory.Instance);
        await ServerHostingComposition.ConfigureBuilderAsync(services, topology, args, token);
        await using var application = ServerApplication.Build(services);
        var provider = application.Services;
        await ServerHostingComposition.OpenStorageAsync(provider, token);
        var sampler = provider.Require<RangeResourceSampler>();
        var catalog = provider.Require<CatalogHostState>();
        var telemetry = provider.Require<RangeTelemetry>();
        var planner = SingleWorker<RangePlacementWorker>(provider.All<INodeService>());
        _ = await Assert.That(ReferenceEquals(provider.Require<IRangeObservationPeer>(), provider.Require<RangeObservationExchange>())).IsTrue();
        var relocation = SingleWorker<RangeRelocationWorker>(provider.All<INodeService>());
        await relocation.ReconcileAsync(token);
        await planner.ObserveAsync(token);
        _ = await Assert.That(planner.Latest).IsNull();
        var worker = SingleWorker<RangeTelemetryWorker>(provider.All<INodeService>());
        _ = await Assert.That(catalog.Manifest.ClusterId).IsEqualTo(manifest.ClusterId);
        _ = await Assert.That(ReferenceEquals(provider.Require<IRangeDemandMeter>(), telemetry)).IsTrue();
        _ = await Assert.That(await sampler.CaptureAsync(token)).IsEqualTo(RangeHostResources.Missing);

        await AssertSamplingAsync(telemetry, worker, token);
    }

    private static async Task AssertSamplingAsync(RangeTelemetry telemetry, RangeTelemetryWorker worker, CancellationToken token)
    {
        // The real worker must invalidate this same meter before the first map has committed.
        var policy = new RangeSamplingPolicy(1, 1, 1);
        var before = telemetry.Rotate(policy);
        await worker.SampleAsync(token);
        var after = telemetry.Rotate(policy);
        _ = await Assert.That(after.Sequence).IsEqualTo(before.Sequence + 2);
        _ = await Assert.That(after.Policy.Valid).IsFalse();
        _ = await Assert.That(telemetry.Latest).IsNull();
    }

    private static GenesisManifest Manifest()
    {
        var nodes = new[] { Node("a"), Node("b"), Node("c") };
        return new GenesisManifest(GenesisManifest.RangeVersion, Guid.NewGuid(), [.. nodes])
        {
            InitialGroups = 1,
            PlacementBudget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(nodes[0]), Host(nodes[1]), Host(nodes[2])]),
        };

        static CatalogNodeIdentity Node(string name)
        {
            return new CatalogNodeIdentity(
                name,
                Guid.NewGuid(),
                new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6000"),
                new Uri($"rediss://{name}.example:7200"));
        }

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node)
        {
            return new RangePlacementBudgetHost(
                node.NodeId,
                node.Incarnation,
                node.NodeId,
                node.NodeId,
                true,
                64,
                32,
                new RangePlacementResources(100, 100, 100, 100, 100),
                default,
                new RangePlacementResources(1, 1, 1, 1, 1));
        }
    }

    private static T SingleWorker<T>(IEnumerable<INodeService> services)
        where T : class, INodeService
    {
        var matches = new List<T>();
        foreach (var service in services)
        {
            if (service is T worker)
                matches.Add(worker);
        }

        return matches.Count == 1 ? matches[0] : throw new InvalidOperationException("Expected a single worker registration.");
    }
}
