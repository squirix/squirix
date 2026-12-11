using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks dynamic cluster settings through the public server options.</summary>
public sealed class CatalogSettingsTests
{
    /// <summary>An explicit genesis path selects catalog startup and survives public options validation and copying.</summary>
    [Test]
    public async Task CopiesGenesisSettings()
    {
        var options = Bootstrap();
        options.GenesisManifestPath = "genesis.json";
        options.Validate();

        var copied = new SquirixServerOptions();
        Configurator.CopyOptions(options, copied);

        _ = await Assert.That(copied.UsesClusterCatalog).IsTrue();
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
            NativeAddress = new Uri("https://joiner.example:6100"),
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

    /// <summary>Operator-approved metadata replacement settings are validated and copied without aliasing.</summary>
    [Test]
    public async Task CopiesMetadataReplacement()
    {
        var options = Bootstrap();
        var operation = Guid.NewGuid();
        var intent = new SquirixServerMetadataReplacementOptions { OperationId = operation, CandidateNodeId = "d", ReplacedNodeId = "c" };
        options.MetadataReplacement = intent;
        options.Validate();

        var copied = new SquirixServerOptions();
        Configurator.CopyOptions(options, copied);
        intent.CandidateNodeId = "c";
        _ = await Assert.That(options.TryValidate(out var failures)).IsFalse();
        _ = await Assert.That(failures[0]).Contains("distinct node IDs", StringComparison.Ordinal);
        var stored = copied.MetadataReplacement!;
        _ = await Assert.That((stored.OperationId, stored.CandidateNodeId, stored.ReplacedNodeId)).IsEqualTo((operation, "d", "c"));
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
    [Arguments("failover")]
    public async Task RejectsIncompatibleBootstrapOptions(string fault)
    {
        var options = Bootstrap();
        options.GenesisManifestPath = "genesis.json";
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
            case "failover":
                options.AutomaticFailoverEnabled = false;
                expected = "automatic failover";
                break;
            default:
                throw new InvalidOperationException("Unknown settings fixture.");
        }

        _ = await Assert.That(options.TryValidate(out var errors)).IsFalse();
        _ = await Assert.That(errors[0]).Contains(expected, StringComparison.Ordinal);
    }

    /// <summary>Legacy ring keys are refused even when their values match the standalone defaults.</summary>
    /// <param name="key">The legacy JSON key in settings.</param>
    /// <param name="value">The corresponding JSON value.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments("peers", "[]")]
    [Arguments("VirtualNodes", "128")]
    [Arguments("ConfigurationGeneration", "1")]
    public async Task RejectsLegacyRingKeys(string key, string value, CancellationToken token)
    {
        using var directory = new TempDirectory("legacy-ring-settings");
        var path = Path.Join(directory, "appsettings.json");
        await File.WriteAllTextAsync(path, $$$$"""{"Squirix":{"Cluster":{"{{{{key}}}}":{{{{value}}}} }}}""", token);

        var (success, error) = await Configurator.ValidateSettingsFileAsync(path, false, token);
        _ = await Assert.That(success).IsFalse();
        _ = await Assert.That(error!).Contains("Static cluster topology is not supported", StringComparison.Ordinal);

        var options = await Configurator.LoadAsync(path, token);
        var copied = new SquirixServerOptions();
        Configurator.CopyOptions(options, copied);
        var failure = await NodeAsyncAssert.ThrowsAsync<ArgumentException>(
            SquirixServer.StartAsync(copied, token).AsTask(), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains("configure GenesisManifestPath or Join", StringComparison.Ordinal);
    }

    /// <summary>A legacy topology is refused before public startup opens its configured data directory.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task StaticStartupLeavesVolumeUntouched(CancellationToken token)
    {
        using var directory = new TempDirectory("legacy-ring-startup");
        var legacy = Path.Join(directory, Ledger.CurrentFileName);
        byte[] original = [11, 12, 13];
        await File.WriteAllBytesAsync(legacy, original, token);
        var options = Bootstrap();
        options.Peers = [new SquirixServerPeerOptions { NodeId = options.NodeId, Uri = options.Uri }];
        options.DataDirectory = directory;

        var failure = await NodeAsyncAssert.ThrowsAsync<ArgumentException>(
            SquirixServer.StartAsync(options, token).AsTask(), TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains("Static cluster topology is not supported", StringComparison.Ordinal);
        _ = await Assert.That(File.Exists(Path.Join(directory, DataDirectoryLock.LockFileName))).IsFalse();
        var after = await File.ReadAllBytesAsync(legacy, token);
        _ = await Assert.That(after.AsSpan().SequenceEqual(original)).IsTrue();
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

    /// <summary>Explicit startup refuses persisted legacy data before acquiring a directory lock.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task GenesisRefusesLegacyVolumeBeforeLock(CancellationToken token)
    {
        using var volume = new TempDirectory("catalog-legacy-volume");
        using var configuration = new TempDirectory("catalog-legacy-settings");
        var legacy = Path.Join(volume, Ledger.CurrentFileName);
        byte[] original = [10, 11, 12];
        await File.WriteAllBytesAsync(legacy, original, token);
        var options = Bootstrap();
        options.GenesisManifestPath = Path.Join(configuration, "genesis.json");
        const string manifest = "{" +
            "\"Version\": 1," +
            "\"ClusterId\": \"00000000-0000-0000-0000-000000000011\"," +
            "\"Voters\": [" +
            "{" +
            "\"NodeId\": \"n1\", \"Incarnation\": \"00000000-0000-0000-0000-000000000001\", \"NativeAddress\": \"https://localhost:6100/\"," +
            "\"PeerAddress\": \"https://localhost:6200/\", \"RespAddress\": \"rediss://localhost:6300/\"" +
            "}," +
            "{" +
            "\"NodeId\": \"n2\", \"Incarnation\": \"00000000-0000-0000-0000-000000000002\", \"NativeAddress\": \"https://localhost:6101/\"," +
            "\"PeerAddress\": \"https://localhost:6201/\", \"RespAddress\": \"rediss://localhost:6301/\"" +
            "}," +
            "{" +
            "\"NodeId\": \"n3\", \"Incarnation\": \"00000000-0000-0000-0000-000000000003\", \"NativeAddress\": \"https://localhost:6102/\"," +
            "\"PeerAddress\": \"https://localhost:6202/\", \"RespAddress\": \"rediss://localhost:6302/\"" +
            "}" +
            "]" +
            "}";
        await File.WriteAllTextAsync(options.GenesisManifestPath, manifest, token);
        var attempt = CatalogHosting.ReadStartupIdentityAsync(options, new PersistenceOptions { DataDir = volume }, token);
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(attempt, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains("Configure a new data directory", StringComparison.Ordinal);
        _ = await Assert.That(File.Exists(Path.Join(volume, DataDirectoryLock.LockFileName))).IsFalse();
        var after = await File.ReadAllBytesAsync(legacy, token);
        _ = await Assert.That(after.AsSpan().SequenceEqual(original)).IsTrue();
    }

    private static SquirixServerOptions Bootstrap() => new()
    {
        NodeId = "n1",
        Uri = new Uri("https://127.0.0.1:6100"),
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        PersistenceEnabled = true,
        ReplicationEnabled = true,
        ReplicaCount = 3,
    };
}
