using System;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies recovery when the admitted data leader loses its activated group's local storage.</summary>
public sealed class DynamicDiskProcessTests
{
    /// <summary>The joined leader's missing group is rebuilt from the surviving quorum without its old disk image.</summary>
    /// <param name="replicas">The number of data voters per group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(180_000)]
    public Task ActivatedGroupRecoversAfterDiskLoss(int replicas, CancellationToken token) =>
        DynamicProcessTests.RunAsync(replicas, DynamicProcessTests.Scenario.ActiveDiskLoss, token);

    internal static async Task VerifyAsync(
        string directory, Guid clusterId, DynamicProcessNode[] nodes, ServerProcess[] originals, CancellationToken token)
    {
        var inspection = nodes[0].Uri;
        var initial = await DynamicTopologyProbe.ReadInitialMapAsync(inspection, nodes.Length, token);
        var key = initial.ExpansionKey();
        var (source, initialEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, key, 1, token);
        using var candidate = new DynamicProcessNode("disk-candidate");
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(inspection);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-disk", token);
        await cache.SetAsync(key, "original", cancellationToken: token);

        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], nodes.Length, token);
        await DynamicWholeBalanceTests.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        var (target, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, key, initialEpoch + 2, token);
        _ = await Assert.That(epoch).IsEqualTo(initialEpoch + 2);
        _ = await Assert.That(target).IsNotEqualTo(source);
        _ = await Assert.That(Array.IndexOf(voters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        var former = await DynamicTopologyProbe.FindLeaderAsync(inspection, key, epoch, null, token);
        _ = await Assert.That(former.Endpoint).IsEqualTo(joined.Uri);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("original");
        await cache.SetAsync(key, "confirmed-before-disk-loss", cancellationToken: token);

        await joined.StopAsync(token);
        var activePath = Path.Join(directory, candidate.NodeId, "range-data");
        var lostBytes = await ParkGroupAsync(directory, activePath, target, token);
        var replacement = await DynamicTopologyProbe.FindLeaderAsync(inspection, key, epoch, former.Endpoint, token);
        _ = await Assert.That(replacement.Term).IsGreaterThan(former.Term);
        var read = await Eventually.SucceedsAsync(
            (cache, key), static (current, stopping) => current.cache.GetValueAsync(current.key, stopping), TimeSpan.FromSeconds(20), [], token);
        _ = await Assert.That(read.Value).IsEqualTo("confirmed-before-disk-loss");
        await cache.SetAsync(key, "confirmed-with-disk-away", cancellationToken: token);

        await using var rebuilt = await candidate.StartAsync(directory, clusterId, null, nodes.Length, token);
        var leader = Array.Find(originals, node => node.Uri == replacement.Endpoint);
        _ = await Assert.That(leader).IsNotNull();
        await DynamicJoinedFollower.WaitForCurrentCopyAsync((leader!, target, candidate.NodeId), token);
        _ = await Assert.That(await DynamicProcessTests.HasLocalGroupAsync(rebuilt, target, token)).IsTrue();
        _ = await Assert.That(File.Exists(GroupLogFile.ActivePath(activePath, target))).IsTrue();
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("confirmed-with-disk-away");
        await SaveAsync(directory, (nodes.Length, target, epoch), (former, replacement), lostBytes, token);
    }

    private static async Task<long> ParkGroupAsync(string directory, string volume, string group, CancellationToken token)
    {
        var wal = new FileInfo(GroupLogFile.ActivePath(volume, group));
        _ = await Assert.That(wal.Exists).IsTrue();
        var size = wal.Length;
        var active = wal.Directory!.FullName;
        var parked = Path.Join(directory, "unmounted-target-group");
        token.ThrowIfCancellationRequested();
        Directory.Move(active, parked);
        _ = await Assert.That(Directory.Exists(active)).IsFalse();
        _ = await Assert.That(File.Exists(Path.Join(parked, wal.Name))).IsTrue();
        return size;
    }

    private static Task SaveAsync(
        string directory,
        (int Width, string Group, ulong Epoch) placement,
        ((Uri Endpoint, ulong Term) Victim, (Uri Endpoint, ulong Term) Replacement) fault,
        long lostBytes,
        CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var summary = new JsonObject
        {
            ["replicas"] = placement.Width,
            ["group"] = placement.Group,
            ["epoch"] = placement.Epoch,
            ["originalWalBytes"] = lostBytes,
            ["victim"] = fault.Victim.Endpoint.AbsoluteUri,
            ["victimTerm"] = fault.Victim.Term,
            ["replacement"] = fault.Replacement.Endpoint.AbsoluteUri,
            ["replacementTerm"] = fault.Replacement.Term,
        };
        var name = string.Create(CultureInfo.InvariantCulture, $"rf{placement.Width}-active-disk-loss.json");
        return File.WriteAllTextAsync(Path.Join(results, name), summary.ToJsonString(), token);
    }
}
