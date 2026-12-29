using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Validates the RF=3 compose demos: three nodes with persistence and mTLS.</summary>
public sealed class ComposeConfigurationTests
{
    /// <summary>Development compose matches the RF=3 layout with mTLS.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DevComposeMatchesRfThreeLayout(CancellationToken cancellationToken)
    {
        var root = RepositoryRootFinder.Find();
        _ = await AssertComposeFileAsync(root, "docker-compose.yml", "SQUIRIX_CLUSTER_MTLS_CERT_PFX_PASSWORD=", "dev-docker-mtls", true, cancellationToken);
    }

    /// <summary>The mounted manifest admits the three demo groups. Expansion uses only the join path.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RangeManifestMatchesExpansion(CancellationToken cancellationToken)
    {
        var docker = Path.Join(RepositoryRootFinder.Find(), "docker");
        var manifest = await CatalogGenesisStore.ReadExplicitManifestAsync(Path.Join(docker, "dynamic-genesis.json"), cancellationToken);
        _ = await Assert.That(manifest.Version).IsEqualTo(GenesisManifest.RangeVersion);
        _ = await Assert.That(manifest.DataReplicaCount).IsEqualTo(3);
        _ = await Assert.That(manifest.PlacementBudget!.Hosts.Length).IsEqualTo(3);
        var plans = RangeGroupAdmission.Initial(manifest);
        _ = await Assert.That(plans.Length).IsEqualTo(3);
        foreach (var voter in manifest.Voters)
        {
            var folder = string.Create(
                voter.NodeId.Length,
                voter.NodeId,
                static (chars, id) =>
                {
                    for (var i = 0; i < id.Length; i++)
                        chars[i] = char.ToLowerInvariant(id[i]);
                });
            var path = Path.Join(docker, "node-" + folder, "appsettings.json");
            var node = await Configurator.LoadAsync(path, cancellationToken);
            _ = await Assert.That(Guid.Parse(node.ClusterId)).IsEqualTo(manifest.ClusterId);
            _ = await Assert.That(node.NodeId).IsEqualTo(voter.NodeId);
            _ = await Assert.That(node.Uri).IsEqualTo(voter.NativeAddress);
            _ = await Assert.That(node.Join).IsNull();
            using var volume = new TempDirectory("compose-bootstrap");
            CatalogGenesisFile initial;
            using (var opened = await RangeVolume.OpenAsync(volume, manifest.ClusterId, cancellationToken))
                initial = await new CatalogGenesisStore(opened.DataDirectory).AuthorizeAsync(node.NodeId, manifest, cancellationToken);
            using var reopened = await RangeVolume.OpenAsync(volume, manifest.ClusterId, cancellationToken);
            var recovered = await new CatalogGenesisStore(reopened.DataDirectory).AuthorizeAsync(node.NodeId, null, cancellationToken);
            _ = await Assert.That(recovered.Digest).IsEqualTo(initial.Digest);
            _ = await Assert.That(recovered.LocalIncarnation).IsEqualTo(voter.Incarnation);
            _ = await Assert.That(recovered.Manifest.PlacementBudget!.SameAs(manifest.PlacementBudget)).IsTrue();
        }

        var expansion = await Configurator.LoadAsync(Path.Join(docker, "node-d", "dynamic-appsettings.json"), cancellationToken);
        _ = await Assert.That(Guid.Parse(expansion.ClusterId)).IsEqualTo(manifest.ClusterId);
        _ = await Assert.That(expansion.NodeId).IsEqualTo("D");
        _ = await Assert.That(expansion.GenesisManifestPath).IsNull();
        _ = await Assert.That(manifest.IsVoter(expansion.NodeId)).IsFalse();
        CatalogHosting.RequireRangeJoinPolicy(Configurator.ToClusterConfig(expansion));
        var join = expansion.Join!;
        _ = await Assert.That(join.NativeAddress).IsEqualTo(expansion.Uri);
        _ = await Assert.That(join.Seeds.Count).IsEqualTo(2);
        foreach (var seed in join.Seeds)
            _ = await Assert.That(seed.Uri).IsEqualTo(manifest.RequireMember(seed.NodeId).PeerAddress);
    }

    /// <summary>Release compose matches the RF=3 layout with homogeneous images.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReleaseComposeMatchesRfThreeLayout(CancellationToken cancellationToken)
    {
        var root = RepositoryRootFinder.Find();
        var releaseCompose = await AssertComposeFileAsync(root, "docker-compose.release.yml", "SQUIRIX_CLUSTER_MTLS_CERT_PFX_PASSWORD=", "${", false, cancellationToken);
        await AssertHomogeneousImageVersionAsync(releaseCompose);
    }

    /// <summary>All compose node settings enable persistence and agree on the RF=3 topology.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SharedSettingsMatchRfThreeLayout(CancellationToken cancellationToken)
    {
        var root = RepositoryRootFinder.Find();
        await AssertSettingsAsync(Path.Join(root, "docker", "node-a", "appsettings.json"), "A", cancellationToken);
        await AssertSettingsAsync(Path.Join(root, "docker", "node-b", "appsettings.json"), "B", cancellationToken);
        await AssertSettingsAsync(Path.Join(root, "docker", "node-c", "appsettings.json"), "C", cancellationToken);
    }

    private static async Task<string> AssertComposeFileAsync(
        string root,
        string fileName,
        string pfxKey,
        string expectedValue,
        bool exactValue,
        CancellationToken cancellationToken)
    {
        var compose = await File.ReadAllTextAsync(Path.Join(root, "docker", fileName), cancellationToken);

        // Each service block wires its own port, certificate, volume, persistence, and mTLS:
        // global fragment counting would pass a miswired layout (for example port 5003 under node-a).
        await AssertServiceBlockAsync(compose, "node-a", "  node-b:", "5001:5000", "node-A.pfx", "nodea-data", (pfxKey, expectedValue, exactValue));
        await AssertServiceBlockAsync(compose, "node-b", "  node-c:", "5002:5000", "node-B.pfx", "nodeb-data", (pfxKey, expectedValue, exactValue));
        await AssertServiceBlockAsync(compose, "node-c", "\nvolumes:", "5003:5000", "node-C.pfx", "nodec-data", (pfxKey, expectedValue, exactValue));
        _ = await Assert.That(compose).Contains("nodeb-data", StringComparison.Ordinal);
        _ = await Assert.That(compose).Contains("nodec-data", StringComparison.Ordinal);
        return compose;
    }

    private static async Task AssertContainsInBlockAsync(string compose, int start, int end, string fragment, string service)
    {
        var index = compose.IndexOf(fragment, start, end - start, StringComparison.Ordinal);
        _ = await Assert.That(index >= 0).IsTrue().Because($"Service '{service}' block does not contain '{fragment}'.");
    }

    /// <summary>Asserts all three services build the same image version without pinning any version value.</summary>
    /// <param name="compose">Compose file text.</param>
    private static async Task AssertHomogeneousImageVersionAsync(string compose)
    {
        const string prefix = "SQUIRIX_VERSION:";
        var starts = new int[8];
        var lengths = new int[8];
        var count = 0;
        var index = 0;
        while ((index = compose.IndexOf(prefix, index, StringComparison.Ordinal)) >= 0 && count < starts.Length)
        {
            var valueStart = index + prefix.Length;
            var lineEnd = compose.AsSpan(valueStart).IndexOf('\n');
            var valueEnd = lineEnd < 0 ? compose.Length : valueStart + lineEnd;
            var isEmpty = compose.AsSpan(valueStart, valueEnd - valueStart).Trim().IsEmpty;
            _ = await Assert.That(isEmpty).IsFalse().Because("Image version value must not be empty.");
            starts[count] = valueStart;
            lengths[count] = valueEnd - valueStart;
            count++;
            index = valueEnd;
        }

        _ = await Assert.That(count).IsEqualTo(3);
        _ = await Assert.That(Version.Parse(VersionAt(compose, starts[0], lengths[0])) >= new Version(0, 3, 0)).IsTrue();
        for (var i = 1; i < count; i++)
        {
            _ = await Assert.That(string.Equals(VersionAt(compose, starts[i], lengths[i]), VersionAt(compose, starts[0], lengths[0]), StringComparison.Ordinal)).IsTrue()
                            .Because("All three nodes must build the same image version.");
        }
    }

    private static async Task AssertPfxValueAsync(string compose, int start, int end, string service, string pfxKey, string expectedValue, bool exactValue)
    {
        var keyIndex = compose.IndexOf(pfxKey, start, end - start, StringComparison.Ordinal);
        _ = await Assert.That(keyIndex >= 0).IsTrue().Because($"Service '{service}' block does not contain '{pfxKey}'.");
        var valueIndex = keyIndex + pfxKey.Length;
        var fitsInBlock = valueIndex + expectedValue.Length <= end;
        _ = await Assert.That(fitsInBlock).IsTrue().Because($"Service '{service}' has an unexpected PFX password value.");
        var matches = string.Compare(compose, valueIndex, expectedValue, 0, expectedValue.Length, StringComparison.Ordinal) == 0;
        _ = await Assert.That(matches).IsTrue().Because($"Service '{service}' has an unexpected PFX password value.");
        if (exactValue)
        {
            var valueEnd = valueIndex + expectedValue.Length;
            var terminated = valueEnd < compose.Length && (compose[valueEnd] == '\r' || compose[valueEnd] == '\n');
            _ = await Assert.That(terminated).IsTrue().Because($"Service '{service}' has an unexpected PFX password value suffix.");
        }
    }

    private static async Task AssertServiceBlockAsync(
        string compose,
        string service,
        string nextMarker,
        string port,
        string cert,
        string volume,
        (string Key, string Expected, bool Exact) pfx)
    {
        var start = compose.IndexOf("  " + service + ":", StringComparison.Ordinal);
        _ = await Assert.That(start >= 0).IsTrue().Because($"Service '{service}' was not found.");
        var end = compose.IndexOf(nextMarker, start, StringComparison.Ordinal);
        _ = await Assert.That(end > start).IsTrue().Because($"Service '{service}' block is not followed by '{nextMarker}'.");

        await AssertContainsInBlockAsync(compose, start, end, port, service);
        await AssertContainsInBlockAsync(compose, start, end, cert, service);
        await AssertContainsInBlockAsync(compose, start, end, volume + ":/data", service);
        await AssertContainsInBlockAsync(compose, start, end, "./dynamic-genesis.json:/app/genesis.json:ro", service);
        await AssertContainsInBlockAsync(compose, start, end, "SQUIRIX_CLUSTER_MTLS_CA_PATH=/mtls/cluster-ca.crt", service);
        await AssertPfxValueAsync(compose, start, end, service, pfx.Key, pfx.Expected, pfx.Exact);
        await AssertContainsInBlockAsync(compose, start, end, "SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT=5100", service);
        await AssertContainsInBlockAsync(compose, start, end, "\"run\", \"--persist\", \"--data-dir\", \"/data\"", service);
    }

    private static async Task AssertSettingsAsync(string path, string nodeId, CancellationToken cancellationToken)
    {
        _ = await Assert.That(File.Exists(path)).IsTrue().Because($"Settings file is missing at '{path}'.");
        await using var stream = File.OpenRead(path);
        using var document = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken);
        var cluster = document.RootElement.GetProperty("Squirix").GetProperty("Cluster");
        _ = await Assert.That(cluster.GetProperty("NodeId").GetString()).IsEqualTo(nodeId);
        _ = await Assert.That(cluster.GetProperty("ReplicaCount").GetInt32()).IsEqualTo(3);
        _ = await Assert.That(cluster.GetProperty("PersistenceEnabled").GetBoolean()).IsTrue();
        _ = await Assert.That(cluster.GetProperty("ReplicationEnabled").GetBoolean()).IsTrue();

        var uri = cluster.GetProperty("Uri").GetString();
        _ = await Assert.That(string.IsNullOrWhiteSpace(uri)).IsFalse();
        _ = await Assert.That(cluster.GetProperty("AutomaticFailoverEnabled").GetBoolean()).IsTrue();
        _ = await Assert.That(cluster.GetProperty("QuorumReadsEnabled").GetBoolean()).IsTrue();
        _ = await Assert.That(cluster.GetProperty("GenesisManifestPath").GetString()).IsEqualTo("genesis.json");
        var (valid, error) = await Configurator.ValidateSettingsFileAsync(path, false, cancellationToken);
        _ = await Assert.That(valid).IsTrue().Because(error ?? "The example must validate without a cluster mode flag.");
    }

    private static string VersionAt(string compose, int start, int length) => compose.AsSpan(start, length).Trim().ToString();
}
