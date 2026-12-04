using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks dynamic cluster settings through the public server options.</summary>
public sealed class CatalogSettingsTests
{
    /// <summary>An explicit genesis path and mode survive public options validation and copying.</summary>
    [Test]
    public async Task CopiesGenesisSettings()
    {
        var options = Bootstrap();
        options.GenesisManifestPath = "genesis.json";
        options.Validate();

        var copied = new SquirixServerOptions();
        Configurator.CopyOptions(options, copied);

        _ = await Assert.That(copied.DynamicClusterEnabled).IsTrue();
        _ = await Assert.That(copied.GenesisManifestPath).IsEqualTo("genesis.json");
        _ = await Assert.That(copied.Peers.Count).IsEqualTo(0);
    }

    /// <summary>Advertised endpoints and seed identities survive copying without aliasing mutable settings.</summary>
    [Test]
    public async Task CopiesJoinSettings()
    {
        var options = Bootstrap();
        options.ClusterId = "00000000-0000-0000-0000-000000000001";
        var seed = new SquirixServerPeerOptions { NodeId = "seed", Uri = new Uri("https://seed.example:5010") };
        options.Join = new SquirixServerJoinOptions
        {
            PeerAddress = new Uri("https://joiner.example:5010"),
            NativeAddress = new Uri("tcp://joiner.example:6100"),
            RespAddress = new Uri("rediss://joiner.example:7200"),
            Seeds = [seed],
        };
        options.Validate();

        var copied = new SquirixServerOptions();
        Configurator.CopyOptions(options, copied);
        seed.Uri = new Uri("https://other.example:5010");
        _ = await Assert.That(copied.Join!.Seeds[0].Uri).IsEqualTo(new Uri("https://seed.example:5010"));
        _ = await Assert.That(copied.Join.PeerAddress).IsEqualTo(options.Join.PeerAddress);
        _ = await Assert.That(copied.Join.NativeAddress).IsEqualTo(options.Join.NativeAddress);
        _ = await Assert.That(copied.Join.RespAddress).IsEqualTo(options.Join.RespAddress);
    }

    /// <summary>Rejects static ring settings and durability or election options that are incompatible with bootstrap.</summary>
    /// <param name="fault">The incompatible configuration field.</param>
    /// <exception cref="InvalidOperationException">The requested fixture is unknown.</exception>
    [Test]
    [Arguments("peers")]
    [Arguments("ring")]
    [Arguments("generation")]
    [Arguments("reads")]
    [Arguments("persistence")]
    [Arguments("missing-mode")]
    public async Task RejectsIncompatibleBootstrapOptions(string fault)
    {
        var options = Bootstrap();
        string expected;
        switch (fault)
        {
            case "peers":
                options.Peers = [new SquirixServerPeerOptions { NodeId = options.NodeId, Uri = options.Uri }];
                expected = "Remove static Peers";
                break;
            case "ring":
                options.VirtualNodes = 24;
                expected = "VirtualNodes";
                break;
            case "generation":
                options.ConfigurationGeneration = 4;
                expected = "ConfigurationGeneration";
                break;
            case "reads":
                options.QuorumReadsEnabled = false;
                expected = "quorum reads";
                break;
            case "persistence":
                options.PersistenceEnabled = false;
                expected = "requires persistence";
                break;
            case "missing-mode":
                options.DynamicClusterEnabled = false;
                options.GenesisManifestPath = "genesis.json";
                expected = "requires DynamicClusterEnabled";
                break;
            default:
                throw new InvalidOperationException("Unknown settings fixture.");
        }

        _ = await Assert.That(options.TryValidate(out var errors)).IsFalse();
        _ = await Assert.That(errors[0]).Contains(expected, StringComparison.Ordinal);
    }

    /// <summary>A fresh voter without explicit authorization cannot initialize a catalog.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FreshVoterRequiresManifest(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-no-explicit-genesis");
        var options = Bootstrap();
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            CatalogHosting.ReadStartupIdentityAsync(options, new PersistenceOptions { DataDir = directory }, cancellationToken),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(failure.Message).Contains("requires an explicit GenesisManifestPath", StringComparison.Ordinal);
    }

    private static SquirixServerOptions Bootstrap() => new()
    {
        DynamicClusterEnabled = true,
        NodeId = "n1",
        Uri = new Uri("https://127.0.0.1:6100"),
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        PersistenceEnabled = true,
        ReplicationEnabled = true,
        ReplicaCount = 3,
    };
}
