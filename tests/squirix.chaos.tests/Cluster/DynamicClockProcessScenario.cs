extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Sdk::Squirix.Transport;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using CacheSdk = Sdk::Squirix;

namespace Squirix.ChaosTests.Cluster;

internal static class DynamicClockProcessScenario
{
    /// <summary>Margin against the host clock while only the candidate uses libfaketime.</summary>
    private const int ReferenceMarginSeconds = 1;

    private const int StepSeconds = 240;
    private static readonly string ClockKey = RangeProcessKeys.Moving("clock-reference");
    private static readonly string ControlKey = RangeProcessKeys.Moving("clock-control");

    private static readonly string Key = RangeProcessKeys.Moving("clock-expiry");

    internal static async Task VerifyAsync(string directory, Guid clusterId, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var inspection = nodes[0].Uri;
        var (source, initialEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, Key, 1, token);
        var clock = Path.Join(directory, "clock-candidate.offset");
        await File.WriteAllTextAsync(clock, "+000\n", token);
        using var candidate = new DynamicProcessNode("clock-candidate", clock);
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], nodes.Length, token);

        await DynamicDeployment.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        var (target, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, Key, initialEpoch + 2, token);
        var membership = await CheckVotersAsync(voters, nodes.Length, candidate.NodeId, (initialEpoch, epoch), (source, target));
        var leader = await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, null, token);
        _ = await Assert.That(leader.Endpoint).IsEqualTo(joined.Uri);

        var options = new SquirixClientOptions();
        options.Endpoints.Add(inspection);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-clock", token);
        var deadline = await ConfirmValuesAsync(cache, token);
        await cache.SetAsync(ClockKey, "clock-reference", new CacheSdk.CacheEntryOptions { Expiration = TimeSpan.FromMinutes(10) }, token);
        var baseline = await SampleClockAsync(joined, clock, 0, token);
        var initial = await ProbeDeadlineAsync(cache, token);
        var slow = await SampleClockAsync(joined, clock, -StepSeconds, token);
        var behind = await ProbeDeadlineAsync(cache, token);
        _ = await Assert.That((behind - initial).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That(await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, null, token)).IsEqualTo(leader);
        var fast = await SampleClockAsync(joined, clock, StepSeconds, token);
        var refusal = await ConfirmRefusalAsync(cache, deadline, token);
        var stepped = await ProbeDeadlineAsync(cache, token);
        _ = await Assert.That((stepped - initial).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That(await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, null, token)).IsEqualTo(leader);

        await joined.StopAsync(token);
        var replacement = await DynamicTopologyProbe.FindLeaderAsync(inspection, Key, epoch, leader.Endpoint, token);
        _ = await Assert.That(replacement.Term).IsGreaterThan(leader.Term);
        var recovery = await VerifyRecoveryAsync(cache, deadline, token);
        var restored = await ProbeDeadlineAsync(cache, token);
        _ = await Assert.That((restored - initial).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        var (recoveredGroup, recoveredEpoch, recoveredVoters) = await DynamicTopologyProbe.ReadOwnershipAsync(inspection, Key, epoch, token);
        _ = await Assert.That((recoveredGroup, recoveredEpoch)).IsEqualTo((target, epoch));
        _ = await Assert.That(membership.SetEquals(recoveredVoters)).IsTrue();
        _ = await Assert.That(recoveredVoters.Length).IsEqualTo(nodes.Length);
        await SaveAsync(
            directory,
            (voters, target, epoch),
            (leader, replacement),
            (deadline, refusal, recovery),
            (initial, behind, stepped, restored),
            (baseline, slow, fast),
            token);
    }

    private static async Task<HashSet<string>> CheckVotersAsync(
        string[] voters,
        int count,
        string candidate,
        (ulong Before, ulong After) epoch,
        (string Source, string Target) groups)
    {
        _ = await Assert.That(epoch.After).IsEqualTo(epoch.Before + 2);
        _ = await Assert.That(groups.Target).IsNotEqualTo(groups.Source);
        var membership = new HashSet<string>(voters, StringComparer.Ordinal);
        _ = await Assert.That((membership.Count, voters.Length)).IsEqualTo((count, count));
        _ = await Assert.That(Array.IndexOf(voters, candidate)).IsGreaterThanOrEqualTo(0);
        return membership;
    }

    private static async Task<DateTime> ConfirmValuesAsync(CacheSdk.ICache<string> cache, CancellationToken token)
    {
        await cache.SetAsync(ControlKey, "retained-control", cancellationToken: token);
        await cache.SetAsync(Key, "before-expiry", new CacheSdk.CacheEntryOptions { Expiration = TimeSpan.FromMinutes(3) }, token);
        var before = await cache.GetEntryAsync(Key, token);
        _ = await Assert.That(before.Found).IsTrue();
        _ = await Assert.That(before.Entry!.Value).IsEqualTo("before-expiry");
        var deadline = before.Entry.ExpiresUtc!.Value;
        _ = await Assert.That(deadline).IsGreaterThan(DateTime.UtcNow);
        _ = await Assert.That(deadline).IsLessThan(DateTime.UtcNow.AddSeconds(StepSeconds));
        return deadline;
    }

    private static async Task<DateTime> ProbeDeadlineAsync(CacheSdk.ICache<string> cache, CancellationToken token)
    {
        // A step invalidates in-flight votes. Establish a new read round on the same range before sampling TTL.
        _ = await Assert.That((await cache.GetValueAsync(ControlKey, token)).Value).IsEqualTo("retained-control");
        var start = TimeProvider.System.GetTimestamp();
        var probe = await cache.GetEntryAsync(ClockKey, token);
        _ = await Assert.That(TimeProvider.System.GetElapsedTime(start)).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That(probe.Found).IsTrue();
        _ = await Assert.That(probe.Entry!.Value).IsEqualTo("clock-reference");
        var deadline = probe.Entry.ExpiresUtc!.Value;
        var expiration = await cache.GetExpirationAsync(ClockKey, token);
        _ = await Assert.That(expiration is { Found: true, HasExpiration: true }).IsTrue();
        _ = await Assert.That((DateTime.UtcNow + expiration.Expiration!.Value - deadline).Duration()).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        return deadline;
    }

    private static Task SaveAsync(
        string directory,
        (string[] Voters, string Group, ulong Epoch) placement,
        ((Uri Endpoint, ulong Term) Victim, (Uri Endpoint, ulong Term) Replacement) fault,
        (DateTime Deadline, Refusal Refused, Recovery Recovered) observations,
        (DateTime Baseline, DateTime Behind, DateTime Stepped, DateTime Restored) probe,
        (JsonObject Baseline, JsonObject Slow, JsonObject Fast) samples,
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
            ["clockBaseline"] = samples.Baseline,
            ["clockSlow"] = samples.Slow,
            ["clockFast"] = samples.Fast,
            ["probeBaselineDeadlineUtc"] = probe.Baseline,
            ["probeBehindDeadlineUtc"] = probe.Behind,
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

    private static async Task<JsonObject> SampleClockAsync(ServerProcess process, string clock, int seconds, CancellationToken token)
    {
        using var update = File.OpenHandle(clock, FileMode.Open, FileAccess.Write, FileShare.ReadWrite);
        var offset = string.Create(CultureInfo.InvariantCulture, $"{seconds:+000;-000;+000}\n");
        await RandomAccess.WriteAsync(update, Encoding.ASCII.GetBytes(offset), 0, token);
        var directory = Path.GetDirectoryName(clock)!;
        var pattern = Path.GetFileName(clock) + ".sample.*";
        _ = await Assert.That(Directory.GetFiles(directory, pattern)).IsEmpty();
        await File.WriteAllTextAsync(clock + ".pending", string.Empty, token);
        var started = DateTime.UtcNow;
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        await process.RequestClockSampleAsync(limit.Token);
        var samples = Directory.GetFiles(directory, pattern);
        while (samples.Length == 0)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(1), TimeProvider.System, limit.Token);
            samples = Directory.GetFiles(directory, pattern);
        }

        _ = await Assert.That(samples.Length).IsEqualTo(1);
        var path = samples[0];
        var sampled = new DateTime(long.Parse(Path.GetExtension(path).AsSpan(1), CultureInfo.InvariantCulture), DateTimeKind.Utc);
        var finished = DateTime.UtcNow;
        File.Delete(path);
        var reference = sampled.AddSeconds(-seconds);
        _ = await Assert.That(finished - started).IsLessThan(TimeSpan.FromSeconds(ReferenceMarginSeconds));
        _ = await Assert.That(reference).IsGreaterThanOrEqualTo(started);
        _ = await Assert.That(reference).IsLessThanOrEqualTo(finished);
        return new JsonObject { ["pid"] = process.Id, ["startedUtc"] = started, ["sampledUtc"] = sampled, ["finishedUtc"] = finished };
    }

    private static async Task<Refusal> ConfirmRefusalAsync(CacheSdk.ICache<string> cache, DateTime deadline, CancellationToken token)
    {
        var error = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException>(cache.GetValueAsync(Key, token), TimeSpan.FromSeconds(25), TimeProvider.System, token);
        var refused = DateTime.UtcNow;
        _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((CacheTransportStatusCode.Unavailable, "replica_expiration_pending"));
        _ = await Assert.That(refused.AddSeconds(ReferenceMarginSeconds)).IsLessThan(deadline);
        _ = await Assert.That(refused.AddSeconds(StepSeconds - ReferenceMarginSeconds)).IsGreaterThan(deadline);
        return new Refusal(refused, nameof(CacheTransportStatusCode.Unavailable), error.Message);
    }

    private static async Task<Recovery> VerifyRecoveryAsync(CacheSdk.ICache<string> cache, DateTime deadline, CancellationToken token)
    {
        var after = await Eventually.SucceedsAsync(cache, static (warmed, stopping) => warmed.GetEntryAsync(Key, stopping), TimeSpan.FromSeconds(25), [], token);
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

    private sealed record Recovery(DateTime At, DateTime Deadline, string Value, bool Removed, DateTime Deleted, string Recreated, DateTime Verified);

    private sealed record Refusal(DateTime At, string Status, string Detail);
}
