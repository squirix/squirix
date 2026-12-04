using System;
using System.Diagnostics;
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

/// <summary>Verifies the committed slot distribution after an RF3 cluster admits a fourth process.</summary>
public sealed class DynamicWholeBalanceTests
{
    /// <summary>The four serving groups each receive exactly one quarter of all slots.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(4_320_000)]
    public Task RfThreeExpansionBalancesAllSlots(CancellationToken token) => DynamicProcessTests.RunWholeBalanceAsync(token);

    internal static async Task VerifyAsync(string directory, Guid clusterId, (DynamicProcessNode Inspection, DynamicProcessNode Seed) nodes, CancellationToken token)
    {
        const string moving = "process4193";
        const string stationary = "{dynamic-join-stationary}balanced";
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(nodes.Inspection.Uri);
        await using var client = await SquirixClient.ConnectAsync(options, LoopbackHttp.CreateTlsOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-balance", token);
        await cache.SetAsync(moving, "moving-confirmed", cancellationToken: token);
        await cache.SetAsync(stationary, "stationary-confirmed", cancellationToken: token);

        using var candidate = new DynamicProcessNode("balance-candidate");
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var started = Stopwatch.GetTimestamp();
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes.Seed, 3, token);
        var (revision, smallest, moved, ranges) = await DynamicTopologyProbe.WaitForBalancedSlotCountsAsync(joined.Uri, 4, TimeSpan.FromMinutes(70), token);
        var summary = new JsonObject
        {
            ["revision"] = revision,
            ["slotsPerGroup"] = smallest,
            ["movedSlots"] = moved,
            ["ranges"] = ranges,
            ["seconds"] = Stopwatch.GetElapsedTime(started).TotalSeconds,
        };
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        await File.WriteAllTextAsync(Path.Join(results, "rf3-whole-balance.json"), summary.ToJsonString(), token);
        _ = await Assert.That((smallest, moved)).IsEqualTo((4096, 4096));
        _ = await Assert.That(ranges).IsLessThanOrEqualTo(6);
        _ = await Assert.That((await cache.GetValueAsync(moving, token)).Value).IsEqualTo("moving-confirmed");
        _ = await Assert.That((await cache.GetValueAsync(stationary, token)).Value).IsEqualTo("stationary-confirmed");
    }
}
