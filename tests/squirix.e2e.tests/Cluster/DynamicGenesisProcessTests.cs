using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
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

    /// <summary>Restarts after local identity publication and after metadata commit while the range map remains unpublished.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(130_000)]
    public Task RestartsAtGenesisPublicationBoundaries(CancellationToken token) =>
        DynamicProcessTests.RunAsync(5, DynamicProcessTests.Scenario.GenesisPublication, token);

    internal static async Task VerifyPublicationAsync(
        (string Directory, Guid ClusterId, string Manifest) deployment, DynamicProcessNode[] nodes, CancellationToken token)
    {
        const string identityFile = "cluster-genesis";
        var root = Path.Join(deployment.Directory, nodes[0].NodeId);
        var disk = await GenesisPublicationProbe.PrepareVolumeAsync(root, deployment.ClusterId, token);
        var unpublished = Path.Join(disk, "cluster-genesis.tmp");
        await File.WriteAllBytesAsync(unpublished, [0x7b, 0x22], token);
        byte[] identity;
        await using (var sole = await nodes[0].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, deployment.Manifest, nodes.Length, token))
        {
            identity = await File.ReadAllBytesAsync(Path.Join(disk, identityFile), token);
            _ = await Assert.That(identity.Length).IsGreaterThan(2);
            _ = await Assert.That(File.Exists(unpublished)).IsFalse();
            var uncommitted = await GenesisPublicationProbe.InspectAsync(disk, token);
            _ = await Assert.That((uncommitted.Membership, uncommitted.Published)).IsEqualTo((false, false));
            await sole.StopAsync(token);
        }

        await HoldBeforeRangePublicationAsync(deployment, nodes, disk, token);
        await FinishPublicationAsync(deployment, nodes, token);
        var published = await GenesisPublicationProbe.InspectAsync(disk, token);
        _ = await Assert.That((published.Cluster, published.Membership, published.Published)).IsEqualTo((deployment.ClusterId, true, true));
        var recovered = await File.ReadAllBytesAsync(Path.Join(disk, identityFile), token);
        _ = await Assert.That(recovered.AsSpan().SequenceEqual(identity)).IsTrue();
    }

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
        var durable = Path.Join(deployment.Directory, nodes[^1].NodeId, "range-data", "cluster-genesis");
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

        await Task.WhenAll(running[0].StopAsync(token), running[1].StopAsync(token), restored.StopAsync(token));
        await VerifySeedlessMajorityAsync(deployment, nodes, (group, epoch, voters), token);
    }

    private static async Task VerifySeedlessMajorityAsync(
        (string Directory, Guid ClusterId) deployment,
        DynamicProcessNode[] nodes,
        (string Group, ulong Epoch, string[] Voters) ownership,
        CancellationToken token)
    {
        var (directory, cluster) = deployment;
        await using var a = await nodes[1].StartBeforeReadyAsync(directory, cluster, null, nodes.Length, token);
        await using var b = await nodes[2].StartAsync(directory, cluster, null, nodes.Length, token);
        var (group, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(a.Uri, Key, ownership.Epoch, token);
        _ = await Assert.That((group, epoch)).IsEqualTo((ownership.Group, ownership.Epoch));
        _ = await Assert.That(voters.AsSpan().SequenceEqual(ownership.Voters)).IsTrue();
        var checkpoint = await GenesisPublicationProbe.InspectAsync(Path.Join(directory, nodes[1].NodeId, "range-data"), token);
        _ = await Assert.That((checkpoint.Cluster, checkpoint.Membership, checkpoint.Published)).IsEqualTo((cluster, true, true));

        var options = new SquirixClientOptions { ClusterRoutingEnabled = true, Endpoints = { a.Uri } };
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-genesis", token);
        var warm = await Eventually.SucceedsAsync(
            cache, static (current, stopping) => current.GetValueAsync(Key, stopping), TimeSpan.FromSeconds(25), [], token);
        _ = await Assert.That((warm.Found, warm.Value)).IsEqualTo((true, "original-cluster-value"));
        await DynamicRouteMetrics.VerifyDirectReadAsync([a, b], null, (cache, Key, "original-cluster-value"), token);
        await VerifyBlankJoinerCannotReachSeedAsync(deployment, nodes[0], nodes.Length, token);
    }

    private static async Task VerifyBlankJoinerCannotReachSeedAsync(
        (string Directory, Guid ClusterId) deployment, DynamicProcessNode seed, int replicas, CancellationToken token)
    {
        using var candidate = new DynamicProcessNode("offline-seed-applicant");
        var (directory, cluster) = deployment;
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(JoinAsync(), TimeSpan.FromSeconds(25), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains("No configured seed could reach the metadata leader for admission.", StringComparison.Ordinal);
        var disk = Path.Join(directory, candidate.NodeId, "range-data");
        _ = await Assert.That(File.Exists(Path.Join(disk, "cluster-join-request"))).IsTrue();
        _ = await Assert.That(File.Exists(Path.Join(disk, "cluster-join-receipt"))).IsFalse();
        return;

        async Task JoinAsync()
        {
            await using var unexpected = await candidate.JoinAsync(directory, cluster, seed, replicas, token);
        }
    }

    private static async Task HoldBeforeRangePublicationAsync(
        (string Directory, Guid ClusterId, string Manifest) deployment, DynamicProcessNode[] nodes, string disk, CancellationToken token)
    {
        await using var recovered = await nodes[0].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, null, nodes.Length, token);
        await using var second = await nodes[1].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, deployment.Manifest, nodes.Length, token);
        await disk.WaitUntilValueAsync(
            static async (directory, stopping) => (await GenesisPublicationProbe.InspectAsync(directory, stopping)).Membership,
            TimeSpan.FromSeconds(30),
            token);
        var committed = await GenesisPublicationProbe.InspectAsync(disk, token);
        _ = await Assert.That((committed.Cluster, committed.Membership, committed.Published)).IsEqualTo((deployment.ClusterId, true, false));
        _ = await Assert.That(committed.Revision).IsGreaterThan(0UL);
        await Task.WhenAll(recovered.StopAsync(token), second.StopAsync(token));
        var persisted = await GenesisPublicationProbe.InspectAsync(disk, token);
        _ = await Assert.That(persisted.Cluster).IsEqualTo(deployment.ClusterId);
        _ = await Assert.That(persisted.Revision).IsGreaterThanOrEqualTo(committed.Revision);
        _ = await Assert.That((persisted.Membership, persisted.Published)).IsEqualTo((true, false));
    }

    private static async Task FinishPublicationAsync(
        (string Directory, Guid ClusterId, string Manifest) deployment, DynamicProcessNode[] nodes, CancellationToken token)
    {
        await using var first = await nodes[0].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, null, nodes.Length, token);
        await using var second = await nodes[1].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, null, nodes.Length, token);
        await using var third = await nodes[2].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, deployment.Manifest, nodes.Length, token);
        await using var fourth = await nodes[3].StartBeforeReadyAsync(deployment.Directory, deployment.ClusterId, deployment.Manifest, nodes.Length, token);
        await using var fifth = await nodes[4].StartAsync(deployment.Directory, deployment.ClusterId, deployment.Manifest, nodes.Length, token);
        var (_, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(first.Uri, Key, 1, token);
        _ = await Assert.That(epoch).IsEqualTo(1UL);
        _ = await Assert.That(voters.Length).IsEqualTo(nodes.Length);
        foreach (var node in nodes)
            _ = await Assert.That(Array.IndexOf(voters, node.NodeId)).IsGreaterThanOrEqualTo(0);

        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(first.Uri);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("genesis-publication", token);
        _ = await Assert.That((await cache.GetValueAsync(Key, token)).Found).IsFalse();
        await cache.SetAsync(Key, "after-first-range-publication", cancellationToken: token);
        _ = await Assert.That((await cache.GetValueAsync(Key, token)).Value).IsEqualTo("after-first-range-publication");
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
        return;

        async Task RestartAsync()
        {
            await using var unexpected = await voter.StartAsync(deployment.Directory, deployment.ClusterId, conflicting, 3, token);
        }
    }
}
