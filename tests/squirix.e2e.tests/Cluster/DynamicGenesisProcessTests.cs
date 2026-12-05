using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Protects the persisted cluster identity against a different operator manifest.</summary>
public sealed class DynamicGenesisProcessTests
{
    private const string Key = "process4193";

    /// <summary>A persisted voter rejects a changed genesis and resumes the original epoch and data without seeds.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(120_000)]
    public Task ChangedManifestCannotRebootstrap(CancellationToken token) =>
        DynamicProcessTests.RunAsync(3, DynamicProcessTests.Scenario.ConflictingGenesis, token);

    internal static async Task VerifyAsync(
        (string Directory, Guid ClusterId) deployment, DynamicProcessNode[] nodes, ServerProcess[] running, CancellationToken token)
    {
        var seed = nodes[0].Uri;
        var (group, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, Key, 1, token);
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(seed);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-genesis", token);
        await cache.SetAsync(Key, "original-cluster-value", cancellationToken: token);

        await running[^1].StopAsync(token);
        var durable = Path.Join(deployment.Directory, nodes[^1].NodeId, "cluster-genesis");
        var identity = await File.ReadAllBytesAsync(durable, token);
        var conflicting = await WriteChangedManifestAsync(deployment.Directory, token);
        await VerifyRejectionAsync(deployment, nodes[^1], conflicting, token);
        var afterRefusal = await File.ReadAllBytesAsync(durable, token);
        _ = await Assert.That(afterRefusal.AsSpan().SequenceEqual(identity)).IsTrue();

        File.Delete(conflicting);
        var originallyPublished = Path.Join(deployment.Directory, "genesis.json");
        File.Delete(originallyPublished);
        await using var restored = await nodes[^1].StartAsync(deployment.Directory, deployment.ClusterId, null, nodes.Length, token);
        var (restoredGroup, restoredEpoch, restoredVoters) = await DynamicTopologyProbe.ReadOwnershipAsync(restored.Uri, Key, epoch, token);
        _ = await Assert.That((restoredGroup, restoredEpoch)).IsEqualTo((group, epoch));
        _ = await Assert.That(restoredVoters.AsSpan().SequenceEqual(voters)).IsTrue();
        var read = await Eventually.SucceedsAsync(
            cache, static (current, stopping) => current.GetValueAsync(Key, stopping), TimeSpan.FromSeconds(25), [], token);
        _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, "original-cluster-value"));
    }

    private static async Task<string> WriteChangedManifestAsync(string directory, CancellationToken token)
    {
        var original = await File.ReadAllTextAsync(Path.Join(directory, "genesis.json"), token);
        var manifest = JsonNode.Parse(original)!.AsObject();
        manifest["Voters"]![0]!["PeerAddress"] = "https://localhost:1/";
        var conflicting = Path.Join(directory, "conflicting-genesis.json");
        await File.WriteAllTextAsync(conflicting, manifest.ToJsonString(), token);
        return conflicting;
    }

    private static async Task VerifyRejectionAsync(
        (string Directory, Guid ClusterId) deployment, DynamicProcessNode voter, string conflicting, CancellationToken token)
    {
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            RestartAsync(), TimeSpan.FromSeconds(25), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains("The configured genesis manifest does not match the durable cluster identity.", StringComparison.Ordinal);

        async Task RestartAsync()
        {
            await using var unexpected = await voter.StartAsync(deployment.Directory, deployment.ClusterId, conflicting, 3, token);
        }
    }
}
