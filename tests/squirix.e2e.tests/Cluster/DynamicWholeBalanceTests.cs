using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies the committed slot distribution after a cluster admits one extra process.</summary>
public sealed class DynamicWholeBalanceTests
{
    /// <summary>The four serving groups each receive exactly one quarter of all slots.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_120_000)]
    public Task RfThreeExpansionBalancesAllSlots(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(3, token);

    /// <summary>The six serving groups divide the slot map after a sixth process joins five original RF5 voters.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(9_120_000)]
    public Task RfFiveExpansionBalancesAllSlots(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(5, token);

    internal static async Task VerifyAsync(
        string directory, Guid clusterId, (DynamicProcessNode Inspection, DynamicProcessNode Seed) nodes, int replicas, CancellationToken token)
    {
        const string moving = "process4193";
        const string stationary = "{balance-stationary-10}balanced";
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(nodes.Inspection.Uri);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-balance", token);
        await cache.SetAsync(moving, "moving-confirmed", cancellationToken: token);
        await cache.SetAsync(stationary, "stationary-confirmed", cancellationToken: token);
        var (stationaryGroup, stationaryEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes.Inspection.Uri, stationary, 1, token);

        using var candidate = new DynamicProcessNode("balance-candidate");
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var started = Stopwatch.GetTimestamp();
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes.Seed, replicas, token);
        var (revision, smallest, moved, ranges, voters) = await DynamicTopologyProbe.WaitForBalancedSlotCountsAsync(joined.Uri, replicas, TimeSpan.FromMinutes(150), token);
        var (_, movedEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, moving, 2, token);
        var (retainedGroup, retainedEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, stationary, stationaryEpoch, token);
        _ = await Assert.That((retainedGroup, retainedEpoch)).IsEqualTo((stationaryGroup, stationaryEpoch));
        var summary = new JsonObject
        {
            ["replicas"] = replicas,
            ["groups"] = replicas + 1,
            ["voters"] = voters,
            ["revision"] = revision,
            ["slotsPerGroup"] = smallest,
            ["movedSlots"] = moved,
            ["movingKeyEpoch"] = movedEpoch,
            ["stationaryKeyEpoch"] = retainedEpoch,
            ["ranges"] = ranges,
            ["seconds"] = Stopwatch.GetElapsedTime(started).TotalSeconds,
        };
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var name = string.Create(CultureInfo.InvariantCulture, $"rf{replicas}-whole-balance.json");
        await File.WriteAllTextAsync(Path.Join(results, name), summary.ToJsonString(), token);
        var (minimum, remainder) = Math.DivRem(16_384, replicas + 1);
        _ = await Assert.That(smallest).IsEqualTo(minimum);
        _ = await Assert.That(moved).IsGreaterThanOrEqualTo(minimum);
        _ = await Assert.That(moved).IsLessThanOrEqualTo(minimum + Math.Sign(remainder));
        _ = await Assert.That(ranges).IsLessThanOrEqualTo(2 * replicas);
        _ = await Assert.That((await cache.GetValueAsync(moving, token)).Value).IsEqualTo("moving-confirmed");
        _ = await Assert.That((await cache.GetValueAsync(stationary, token)).Value).IsEqualTo("stationary-confirmed");
    }
}
