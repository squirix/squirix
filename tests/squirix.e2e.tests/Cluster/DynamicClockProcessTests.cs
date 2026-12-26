using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;
using TUnit.Core.Exceptions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Exercises a wall-clock step on the process that owns an activated range.</summary>
public sealed class DynamicClockProcessTests
{
    private const int StepSeconds = 240;

    /// <summary>Margin against the host clock while only the candidate uses libfaketime.</summary>
    private const int ReferenceMarginSeconds = 1;

    private static readonly string Key = RangeProcessKeys.Moving("clock-expiry");
    private static readonly string ControlKey = RangeProcessKeys.Moving("clock-control");
    private static readonly string ClockKey = RangeProcessKeys.Moving("clock-reference");

    /// <summary>A fast leader must refuse uncertain expiry. Its successor preserves the acknowledged value until explicit deletion.</summary>
    /// <param name="replicas">The number of data voters per group.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="SkipTestException">The host cannot run the Linux clock fault.</exception>
    /// <exception cref="InvalidOperationException">The required chaos image lacks libfaketime.</exception>
    [Test]
    [Explicit]
    [RunOn(OS.Linux)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(160_000)]
    public Task ExpirySurvivesFastLeaderExit(int replicas, CancellationToken token)
    {
        LinuxChaos.Require(File.Exists(DynamicProcessNode.ClockLibraryPath), "Clock faults require libfaketime.");
        return DynamicProcessTests.RunAsync(replicas, DynamicProcessTests.Scenario.ExpiryClockFault, token);
    }

    internal static async Task VerifyAsync(string directory, Guid clusterId, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var inspection = nodes[0].Uri;
        var (source, initialEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, Key, 1, token);
        var clock = Path.Join(directory, "clock-candidate.offset");
        await File.WriteAllTextAsync(clock, "+000\n", token);
        using var candidate = new DynamicProcessNode("clock-candidate", clock);
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], nodes.Length, token);

        await DynamicWholeBalanceTests.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        var (target, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, Key, initialEpoch + 2, token);
        _ = await Assert.That(epoch).IsEqualTo(initialEpoch + 2);
        _ = await Assert.That(target).IsNotEqualTo(source);
        var membership = new HashSet<string>(voters, StringComparer.Ordinal);
        _ = await Assert.That((membership.Count, voters.Length)).IsEqualTo((nodes.Length, nodes.Length));
        _ = await Assert.That(Array.IndexOf(voters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        var leader = await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, null, token);
        _ = await Assert.That(leader.Endpoint).IsEqualTo(joined.Uri);

        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(inspection);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-clock", token);
        var deadline = await ConfirmValuesAsync(cache, token);
        await cache.SetAsync(ClockKey, "clock-reference", new CacheEntryOptions { Expiration = TimeSpan.FromMinutes(10) }, token);
        var baseline = await ProbeDeadlineAsync(cache, token);
        var refusal = await StepClockAsync(cache, clock, deadline, token);
        var stepped = await ProbeDeadlineAsync(cache, token);
        var shift = baseline - stepped;
        _ = await Assert.That((shift - TimeSpan.FromSeconds(StepSeconds)).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That(await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, null, token)).IsEqualTo(leader);

        await joined.StopAsync(token);
        var replacement = await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, leader.Endpoint, token);
        _ = await Assert.That(replacement.Term).IsGreaterThan(leader.Term);
        var recovery = await VerifyRecoveryAsync(cache, deadline, token);
        var restored = await ProbeDeadlineAsync(cache, token);
        _ = await Assert.That((restored - baseline).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        var (recoveredGroup, recoveredEpoch, recoveredVoters) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, Key, epoch, token);
        _ = await Assert.That((recoveredGroup, recoveredEpoch)).IsEqualTo((target, epoch));
        _ = await Assert.That(membership.SetEquals(recoveredVoters)).IsTrue();
        _ = await Assert.That(recoveredVoters.Length).IsEqualTo(nodes.Length);
        await SaveAsync(directory, (voters, target, epoch), (leader, replacement), (deadline, refusal, recovery), (baseline, stepped, restored), token);
    }

    private static async Task<DateTime> ProbeDeadlineAsync(ICache<string> cache, CancellationToken token)
    {
        // The SDK rebases the server's remaining TTL to the client clock, revealing the injected offset.
        var start = TimeProvider.System.GetTimestamp();
        var probe = await cache.GetEntryAsync(ClockKey, token);
        _ = await Assert.That(TimeProvider.System.GetElapsedTime(start)).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That(probe.Found).IsTrue();
        _ = await Assert.That(probe.Entry!.Value).IsEqualTo("clock-reference");
        return probe.Entry.ExpiresUtc!.Value;
    }

    private static async Task<DateTime> ConfirmValuesAsync(ICache<string> cache, CancellationToken token)
    {
        await cache.SetAsync(ControlKey, "retained-control", cancellationToken: token);
        await cache.SetAsync(Key, "before-expiry", new CacheEntryOptions { Expiration = TimeSpan.FromMinutes(3) }, token);
        var before = await cache.GetEntryAsync(Key, token);
        _ = await Assert.That(before.Found).IsTrue();
        _ = await Assert.That(before.Entry!.Value).IsEqualTo("before-expiry");
        var deadline = before.Entry.ExpiresUtc!.Value;
        _ = await Assert.That(deadline).IsGreaterThan(DateTime.UtcNow);
        _ = await Assert.That(deadline).IsLessThan(DateTime.UtcNow.AddSeconds(StepSeconds));
        return deadline;
    }

    private static async Task<Refusal> StepClockAsync(ICache<string> cache, string clock, DateTime deadline, CancellationToken token)
    {
        using var update = File.OpenHandle(clock, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
        var offset = string.Create(CultureInfo.InvariantCulture, $"+{StepSeconds:000}\n");
        await RandomAccess.WriteAsync(update, Encoding.ASCII.GetBytes(offset), 0, token);
        var error = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException>(
            cache.GetValueAsync(Key, token), TimeSpan.FromSeconds(25), TimeProvider.System, token);
        var refused = DateTime.UtcNow;
        _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((CacheTransportStatusCode.Unavailable, "replica_expiration_pending"));
        _ = await Assert.That(refused.AddSeconds(ReferenceMarginSeconds)).IsLessThan(deadline);
        _ = await Assert.That(refused.AddSeconds(StepSeconds - ReferenceMarginSeconds)).IsGreaterThan(deadline);
        return new Refusal(refused, nameof(CacheTransportStatusCode.Unavailable), error.Message);
    }

    private static async Task<Recovery> VerifyRecoveryAsync(ICache<string> cache, DateTime deadline, CancellationToken token)
    {
        var after = await Eventually.SucceedsAsync(
            cache, static (warmed, stopping) => warmed.GetEntryAsync(Key, stopping), TimeSpan.FromSeconds(25), [], token);
        var observed = DateTime.UtcNow;
        _ = await Assert.That(after.Found).IsTrue();
        _ = await Assert.That(after.Entry!.Value).IsEqualTo("before-expiry");

        // The SDK reconstructs ExpiresUtc from the remaining TTL at the time of each read.
        var recoveredDeadline = after.Entry.ExpiresUtc!.Value;
        _ = await Assert.That((recoveredDeadline - deadline).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That((await cache.GetValueAsync(ControlKey, token)).Value).IsEqualTo("retained-control");
        var removed = await cache.RemoveAsync(Key, token);
        _ = await Assert.That(removed).IsTrue();
        var missing = await cache.GetValueAsync(Key, token);
        _ = await Assert.That(missing.Found).IsFalse();
        var deleted = DateTime.UtcNow;
        _ = await Assert.That(await cache.TryAddAsync(Key, "fresh-after-delete", cancellationToken: token)).IsTrue();
        var recreated = await cache.GetEntryAsync(Key, token);
        _ = await Assert.That(recreated.Found).IsTrue();
        _ = await Assert.That(recreated.Entry!.Value).IsEqualTo("fresh-after-delete");
        _ = await Assert.That(recreated.Entry.ExpiresUtc).IsNull();
        var verified = DateTime.UtcNow;
        _ = await Assert.That(verified.AddSeconds(ReferenceMarginSeconds)).IsLessThan(deadline);
        return new Recovery(observed, recoveredDeadline, after.Entry.Value!, removed, deleted, recreated.Entry.Value!, verified);
    }

    private static Task SaveAsync(
        string directory,
        (string[] Voters, string Group, ulong Epoch) placement,
        ((Uri Endpoint, ulong Term) Victim, (Uri Endpoint, ulong Term) Replacement) fault,
        (DateTime Deadline, Refusal Refused, Recovery Recovered) observations,
        (DateTime Baseline, DateTime Stepped, DateTime Restored) probe,
        CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var voters = new JsonArray();
        foreach (var voter in placement.Voters)
        {
            JsonNode? node = JsonValue.Create(voter);
            voters.Add(node);
        }

        var summary = new JsonObject
        {
            ["replicas"] = placement.Voters.Length,
            ["group"] = placement.Group,
            ["voters"] = voters,
            ["probeBaselineDeadlineUtc"] = probe.Baseline,
            ["probeSteppedDeadlineUtc"] = probe.Stepped,
            ["probeRestoredDeadlineUtc"] = probe.Restored,
            ["epoch"] = placement.Epoch,
            ["victim"] = fault.Victim.Endpoint.AbsoluteUri,
            ["victimTerm"] = fault.Victim.Term,
            ["replacement"] = fault.Replacement.Endpoint.AbsoluteUri,
            ["replacementTerm"] = fault.Replacement.Term,
            ["stepSeconds"] = StepSeconds,
            ["originalDeadlineUtc"] = observations.Deadline,
            ["referenceMarginSeconds"] = ReferenceMarginSeconds,
            ["refusalStatus"] = observations.Refused.Status,
            ["refusalDetail"] = observations.Refused.Detail,
            ["refusedUnskewedUtc"] = observations.Refused.At,
            ["recoveredUnskewedUtc"] = observations.Recovered.At,
            ["recoveredDeadlineUtc"] = observations.Recovered.Deadline,
            ["recoveredValue"] = observations.Recovered.Value,
            ["removed"] = observations.Recovered.Removed,
            ["missAfterDeleteUtc"] = observations.Recovered.Deleted,
            ["recreatedValue"] = observations.Recovered.Recreated,
            ["recreatedUnskewedUtc"] = observations.Recovered.Verified,
        };
        var name = string.Create(CultureInfo.InvariantCulture, $"rf{placement.Voters.Length}-clock-expiry.json");
        return File.WriteAllTextAsync(Path.Join(results, name), summary.ToJsonString(), token);
    }

    private sealed record Refusal(DateTime At, string Status, string Detail);

    private sealed record Recovery(DateTime At, DateTime Deadline, string Value, bool Removed, DateTime Deleted, string Recreated, DateTime Verified);
}
