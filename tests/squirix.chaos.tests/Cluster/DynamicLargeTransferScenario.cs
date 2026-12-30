extern alias Sdk;

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Runtime.InteropServices;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Sdk::Squirix.Networking.Scurry;
using Sdk::Squirix.Transport;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using CacheSdk = Sdk::Squirix;

namespace Squirix.ChaosTests.Cluster;

internal static class DynamicLargeTransferScenario
{
    private const string Markers = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!?.-";
    private const int ValueBytes = 1024 * 1024;

    internal static async Task VerifyAsync(string directory, Guid clusterId, DynamicProcessNode[] nodes, ServerProcess[] processes, CancellationToken token)
    {
        var options = new SquirixClientOptions();
        options.Endpoints.Add(nodes[0].Uri);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>("dynamic-large", token);
        var (source, oldEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Key(0), 1, token);

        var deadlines = await PrepareAsync(cache, processes, token);

        using var candidate = new DynamicProcessNode("large-candidate");
        await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        var started = Stopwatch.GetTimestamp();
        await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], nodes.Length, token);
        await DynamicDeployment.RequestExpansionAsync(directory, clusterId, nodes, candidate, token);
        var (target, epoch, voters) = await ReadCompletedOwnershipAsync(joined.Uri, oldEpoch + 2, token);
        var movedAfter = Stopwatch.GetElapsedTime(started);
        _ = await Assert.That(epoch).IsEqualTo(oldEpoch + 2);
        _ = await Assert.That(target).IsNotEqualTo(source);
        _ = await Assert.That(Array.IndexOf(voters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        for (var index = 1; index < Markers.Length; index++)
        {
            var (ownerGroup, ownerEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, Key(index), 1, token);
            _ = await Assert.That((ownerGroup, ownerEpoch)).IsEqualTo((target, epoch)).Because(Key(index));
        }

        await VerifyValuesAsync(cache, deadlines, "after transfer", token);

        var (victim, term) = await DynamicTopologyProbe.FindLeaderAsync(joined.Uri, Key(0), epoch, null, token);
        var failed = victim == joined.Uri ? joined : Array.Find(processes, process => process.Uri == victim);
        var survivor = Array.Find(processes, process => process.Uri != victim);
        if (failed == null || survivor == null)
            throw new InvalidOperationException("The published destination and the survivor must be provisioned processes.");

        var faultAt = Stopwatch.GetTimestamp();
        await failed.StopAsync(token);
        var (replacement, replacementTerm) = await DynamicTopologyProbe.FindLeaderAsync(survivor.Uri, Key(0), epoch, victim, token);
        _ = await Assert.That(replacementTerm).IsGreaterThan(term);
        var recovered = await Eventually.SucceedsAsync(cache, static (current, stopping) => current.GetEntryAsync(Key(0), stopping), TimeSpan.FromSeconds(60), [], token);
        var recoveredAfter = Stopwatch.GetElapsedTime(faultAt);
        _ = await Assert.That(recovered.Found).IsTrue();
        await VerifyValuesAsync(cache, deadlines, "after failover", token);
        await SaveAsync(directory, (source, target, epoch, movedAfter), (victim, term, replacement, replacementTerm, recoveredAfter), token);
    }

    private static string Key(int index) => RangeProcessKeys.Moving(string.Create(CultureInfo.InvariantCulture, $"item-{index:D2}"));

    private static async Task<DeadlineWindow[]> PrepareAsync(CacheSdk.ICache<string> cache, ServerProcess[] processes, CancellationToken token)
    {
        // Published ownership does not imply that the current leader can serve Native requests.
        var beforeSeed = await Eventually.SucceedsAsync(cache, static (current, stopping) => current.GetEntryAsync(Key(0), stopping), TimeSpan.FromSeconds(30), [], token);
        _ = await Assert.That(beforeSeed.Found).IsFalse();
        var deadlines = new DeadlineWindow[Markers.Length];
        Array.Fill(deadlines, new DeadlineWindow(0, long.MaxValue));
        try
        {
            await SeedAsync(cache, token);
            await VerifyValuesAsync(cache, deadlines, "before join", token);
        }
        catch (Exception error) when (error is SquirixTransportException or CacheSdk.CommitOutcomeUnknownException)
        {
            await ReportClockRefusalsAsync(processes);

            throw;
        }

        return deadlines;
    }

    private static async Task<(string Group, ulong Epoch, string[] Voters)> ReadCompletedOwnershipAsync(Uri endpoint, ulong epoch, CancellationToken token)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromMinutes(8), TimeProvider.System);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, token);
        while (true)
        {
            try
            {
                return await DynamicTopologyProbe.ReadOwnershipAsync(endpoint, Key(0), epoch, attempt.Token);
            }
            catch (OperationCanceledException) when (!attempt.IsCancellationRequested)
            {
                await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync((await DynamicTopologyProbe.DescribeAsync(endpoint, Key(0), attempt.Token)).AsMemory(), attempt.Token);
            }
        }
    }

    private static async Task ReportClockRefusalsAsync(ServerProcess[] processes)
    {
        // Server stdout is drained on exit. Preserve the original failure even if a process cannot stop.
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        foreach (var member in processes)
        {
            try
            {
                await member.StopAsync(timeout.Token);
                var output = await member.ReadOutputAsync().WaitAsync(timeout.Token);
                var offset = output.LastIndexOf("Replica TTL start refused before append", StringComparison.Ordinal);
                if (offset >= 0)
                {
                    var length = output.AsSpan(offset).IndexOf('\n');
                    TestContext.GetRequiredCurrent().Output.WriteLine($"{member.Uri} {output[offset..(length < 0 ? output.Length : offset + length)]}");
                }
            }
            catch (Exception failure) when (failure is OperationCanceledException or InvalidOperationException or IOException)
            {
                TestContext.GetRequiredCurrent().Output.WriteLine($"{member.Uri} {failure.Message}");
            }
        }
    }

    private static Task SaveAsync(
        string directory,
        (string Source, string Target, ulong Epoch, TimeSpan Duration) move,
        (Uri Victim, ulong Term, Uri Replacement, ulong ReplacementTerm, TimeSpan Recovery) fault,
        CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var summary = new JsonObject
        {
            ["keys"] = Markers.Length,
            ["bytes"] = Markers.Length * ValueBytes,
            ["source"] = move.Source,
            ["destination"] = move.Target,
            ["epoch"] = move.Epoch,
            ["joinToMoveSeconds"] = move.Duration.TotalSeconds,
            ["victim"] = fault.Victim.AbsoluteUri,
            ["victimTerm"] = fault.Term,
            ["replacement"] = fault.Replacement.AbsoluteUri,
            ["replacementTerm"] = fault.ReplacementTerm,
            ["firstSuccessfulReadSeconds"] = fault.Recovery.TotalSeconds,
        };
        return File.WriteAllTextAsync(Path.Join(results, "rf3-large-transfer.json"), summary.ToJsonString(), token);
    }

    private static async Task SeedAsync(CacheSdk.ICache<string> cache, CancellationToken token)
    {
        var expiration = new CacheSdk.CacheEntryOptions { Expiration = TimeSpan.FromMinutes(20) };
        for (var index = 0; index < Markers.Length; index++)
        {
            var payload = new string(Markers[index], ValueBytes);
            await SetSeedEntryAsync(cache, Key(index), payload, expiration, token);
        }
    }

    private static async Task SetSeedEntryAsync(CacheSdk.ICache<string> cache, string key, string value, CacheSdk.CacheEntryOptions expiration, CancellationToken token)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(20));
        try
        {
            while (true)
            {
                try
                {
                    await cache.SetAsync(key, value, expiration, limit.Token);
                    return;
                }
                catch (SquirixTransportException error) when (error.StatusCode == CacheTransportStatusCode.Unavailable &&
                                                              string.Equals(error.Message, ClusterNativeRedirect.RouteUnavailable, StringComparison.Ordinal))
                {
                    // This is a refusal before append. An ambiguous write outcome must still fail the test.
                    await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, limit.Token);
                }
            }
        }
        catch (OperationCanceledException error) when (limit.IsCancellationRequested && !token.IsCancellationRequested)
        {
            throw new TimeoutException($"Native routing did not become available while seeding {key}.", error);
        }
    }

    private static async Task VerifyValuesAsync(CacheSdk.ICache<string> cache, DeadlineWindow[] deadlines, string phase, CancellationToken token)
    {
        var expected = new char[ValueBytes];
        for (var index = 0; index < Markers.Length; index++)
        {
            var key = Key(index);
            var entryStamp = Stopwatch.GetTimestamp();
            var entryStart = DateTime.UtcNow;
            var result = await cache.GetEntryAsync(key, token);
            var entryEnd = DateTime.UtcNow;
            var entryElapsed = Stopwatch.GetElapsedTime(entryStamp);
            _ = await Assert.That(result.Found).IsTrue();
            var entry = result.Entry!;
            var deadline = await Assert.That(entry.ExpiresUtc).IsNotNull();
            _ = await Assert.That(deadline).IsGreaterThan(DateTime.UtcNow);

            // Native returns remaining TTL. The SDK rebases it between the server read and receipt.
            // Relative TTL starts on the quorum clock. Use the first read as the reference,
            // intersecting all reads on the journal's UTC millisecond grid.
            var earliest = deadline - (entryEnd - entryStart);
            var window = deadlines[index].Intersect(earliest, deadline);
            var expirationStamp = Stopwatch.GetTimestamp();
            var started = DateTime.UtcNow;
            var expiration = await cache.GetExpirationAsync(key, token);
            var finished = DateTime.UtcNow;
            var expirationElapsed = Stopwatch.GetElapsedTime(expirationStamp);
            _ = await Assert.That(expiration is { Found: true, HasExpiration: true }).IsTrue().Because(key);
            var remaining = expiration.Expiration!.Value;
            window = window.Intersect(started + remaining, finished + remaining);
            if (window.First > window.Last)
            {
                var entryRead = new DeadlineRead(entryStart, entryEnd, entryElapsed, earliest, deadline);
                var expirationRead = new DeadlineRead(started, finished, expirationElapsed, started + remaining, finished + remaining);
                ReportMismatch(phase, key, deadlines[index], in entryRead, in expirationRead, window);
            }

            _ = await Assert.That(window.First).IsLessThanOrEqualTo(window.Last).Because(key);
            deadlines[index] = window;
            Array.Fill(expected, Markers[index]);
            _ = await Assert.That(expected.AsSpan().SequenceEqual(entry.Value)).IsTrue().Because(Key(index));
        }
    }

    private static void ReportMismatch(string phase, string key, DeadlineWindow previous, in DeadlineRead entry, in DeadlineRead expiration, DeadlineWindow combined)
    {
        var output = TestContext.GetRequiredCurrent().Output;
        var overlap = Math.Min(entry.Latest.Ticks, expiration.Latest.Ticks) - Math.Max(entry.Earliest.Ticks, expiration.Earliest.Ticks);
        output.WriteLine($"TTL mismatch {phase}, key={key}, priorMs=[{previous.First},{previous.Last}], combinedMs=[{combined.First},{combined.Last}], overlapTicks={overlap}");
        output.WriteLine($"GetEntryAsync expiresUtcTicks={entry.Latest.Ticks} {entry.Describe()}");
        output.WriteLine($"GetExpirationAsync remainingTicks={(expiration.Latest - expiration.Finished).Ticks} {expiration.Describe()}");
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct DeadlineRead(DateTime Started, DateTime Finished, TimeSpan Elapsed, DateTime Earliest, DateTime Latest)
    {
        internal string Describe()
        {
            var grid = new DeadlineWindow(0, long.MaxValue).Intersect(Earliest, Latest);
            var timing = $"utcTicks=[{Started.Ticks},{Finished.Ticks}] wallTicks={(Finished - Started).Ticks} monotonicElapsedTicks={Elapsed.Ticks}";
            return $"{timing} deadlineTicks=[{Earliest.Ticks},{Latest.Ticks}] gridMs=[{grid.First},{grid.Last}]";
        }
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct DeadlineWindow(long First, long Last)
    {
        internal DeadlineWindow Intersect(DateTime earliest, DateTime latest) => new(
            Math.Max(First, CeilingMilliseconds(earliest)),
            Math.Min(Last, latest.Ticks / TimeSpan.TicksPerMillisecond));

        private static long CeilingMilliseconds(DateTime time) => (time.Ticks + TimeSpan.TicksPerMillisecond - 1) / TimeSpan.TicksPerMillisecond;
    }
}
