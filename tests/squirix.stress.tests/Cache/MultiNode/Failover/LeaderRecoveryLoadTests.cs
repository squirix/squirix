using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit.Hosting;
using Squirix.StressTests.Fixtures;
using Squirix.StressTests.Support;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.StressTests.Cache.MultiNode.Failover;

/// <summary>Mixed-load evidence for SDK requests across a leader loss, without application retries.</summary>
[Property(StressTrait.TraitName, StressTrait.TraitValue)]
[Explicit]
public sealed class LeaderRecoveryLoadTests
{
    private const int BatchSize = 30;
    private const int Batches = 200;
    private const string CacheName = "leader-recovery-load";
    private const string Group = "nodeA";

    /// <summary>Offers 300 requests per second and stops a leader while the workload continues.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    [NotInParallel]
    public async Task MixedLoadSurvivesLeaderLoss(CancellationToken cancellationToken)
    {
        const string testName = nameof(MixedLoadSurvivesLeaderLoss);
        await using var cluster = await HostedCluster.StartThreeNodeAsync(
            testName,
            FailoverSteps.Options(testName, timing: FailoverTiming.ProductDefaults(testName)),
            true,
            cancellationToken);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (former, formerTerm) = await probe.WaitForStableLeaderAsync(Group, FailoverSteps.ThreeNodes, FailoverSteps.Bound, cancellationToken);
        var survivors = FailoverSteps.Except(FailoverSteps.ThreeNodes, former);
        var cache = await cluster.GetCacheAsync<long>(CacheName, survivors[0], cancellationToken);
        var (keys, reads) = await SeedAsync(cache, cancellationToken);

        var durations = new double[Batches * BatchSize];
        var failures = new ConcurrentQueue<string>();
        var calls = new List<Task>(durations.Length);
        var stopping = Task.CompletedTask;
        var started = Stopwatch.GetTimestamp();
        var gcPause = GC.GetTotalPauseDuration();
        TimeSpan generated;
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(100));
        try
        {
            for (var batch = 0; batch < Batches; batch++)
            {
                _ = await timer.WaitForNextTickAsync(cancellationToken);
                if (batch % 10 == 0)
                    ReportLoad(probe, batch <= 50 ? FailoverSteps.ThreeNodes : survivors, calls, failures.Count, started, gcPause);

                if (batch == 50)
                    stopping = cluster.AbruptShutdownNodeAsync(former).AsTask();

                ScheduleBatch(batch, cache, (keys, reads), calls, durations, failures, cancellationToken);
            }

            generated = Stopwatch.GetElapsedTime(started);
        }
        finally
        {
            // Every started request is joined before the cluster can be disposed, including when scheduling is canceled.
            await Task.WhenAll(Task.WhenAll(calls), stopping);
        }

        var elapsed = Stopwatch.GetElapsedTime(started);
        await cluster.StopNodeAsync(former);
        var (leader, term) = await probe.WaitForStableLeaderAsync(Group, survivors, FailoverSteps.Bound, cancellationToken);
        var audit = await GroupLogAudit.RunAsync(cluster.Cluster, Group, survivors, FailoverSteps.Bound, cancellationToken);
        Array.Sort(durations);
        TestContext.GetRequiredCurrent().Output.WriteLine(
            $"requests={calls.Count}, failures={failures.Count}, offered_rps={calls.Count / generated.TotalSeconds:F1}, elapsed_s={elapsed.TotalSeconds:F2}, p99_ms={durations[(durations.Length * 99 / 100) - 1]:F2}, max_ms={durations[^1]:F2}");

        _ = await Assert.That(failures.Count).IsEqualTo(0).Because(string.Join(Environment.NewLine, failures));
        _ = await Assert.That(audit.ClientEntries).IsEqualTo(keys[0].Length + 1);
        _ = await Assert.That(term).IsGreaterThan(formerTerm);
        _ = await Assert.That(leader).IsNotEqualTo(former);

        // Keep independent readback outside the timed workload. Every even request wrote a unique key.
        var reader = await cluster.GetCacheAsync<long>(CacheName, survivors[1], cancellationToken);
        await VerifyConfirmedWritesAsync(reader, keys, cancellationToken);
    }

    private static async Task InvokeAsync(
        ICache<long> cache,
        (string Key, int Index, bool Write) operation,
        double[] durations,
        ConcurrentQueue<string> failures,
        CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        try
        {
            if (operation.Write)
            {
                await cache.SetAsync(operation.Key, operation.Index, cancellationToken: cancellationToken);
            }
            else
            {
                var read = await cache.GetValueAsync(operation.Key, cancellationToken);
                _ = await Assert.That(read).IsEqualTo(new CacheValueResult<long>(true, 1L));
            }
        }
        catch (Exception exception) when (exception is SquirixTransportException or CommitOutcomeUnknownException)
        {
            failures.Enqueue(
                $"{operation.Index}: write={operation.Write}, group={FailoverSteps.ThreeNodes[operation.Index % 3]}, ms={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F2}, {exception.GetType().Name}: {exception.Message}");
        }
        finally
        {
            durations[operation.Index] = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
        }
    }

    private static void ReportLoad(ClusterLeaderProbe<ClusterStartOptions> probe, IReadOnlyList<string> nodes, List<Task> calls, int failures, long started, TimeSpan gcPause)
    {
        var (observedLeader, observedTerm) = probe.Ledger(Group).Observe(nodes);
        var pending = 0;
        for (var i = 0; i < calls.Count; i++)
        {
            if (!calls[i].IsCompleted)
                pending++;
        }

        TestContext.GetRequiredCurrent().Output.WriteLine(
            $"elapsed_s={Stopwatch.GetElapsedTime(started).TotalSeconds:F2}, sent={calls.Count}, pending={pending}, failures={failures}, leader={observedLeader}, term={observedTerm}, queued={ThreadPool.PendingWorkItemCount}, threads={ThreadPool.ThreadCount}, gc_pause_ms={(GC.GetTotalPauseDuration() - gcPause).TotalMilliseconds:F2}");
    }

    private static void ScheduleBatch(
        int batch,
        ICache<long> cache,
        (string[][] Keys, string[] Reads) data,
        List<Task> calls,
        double[] durations,
        ConcurrentQueue<string> failures,
        CancellationToken cancellationToken)
    {
        for (var offset = 0; offset < BatchSize; offset++)
        {
            var index = (batch * BatchSize) + offset;
            var group = index % 3;
            var write = index % 2 == 0;
            var key = write ? data.Keys[group][index / 6] : data.Reads[group];
            calls.Add(InvokeAsync(cache, (key, index, write), durations, failures, cancellationToken));
        }
    }

    private static async Task<(string[][] Writes, string[] Reads)> SeedAsync(ICache<long> cache, CancellationToken cancellationToken)
    {
        var keys = new string[3][];
        var reads = new string[3];
        for (var i = 0; i < keys.Length; i++)
        {
            var group = FailoverSteps.ThreeNodes[i];
            keys[i] = FailoverSteps.KeysOf(CacheName, group, "write", Batches * BatchSize / 6);
            reads[i] = FailoverSteps.KeysOf(CacheName, group, "read", 1)[0];
            await cache.SetAsync(reads[i], 1L, cancellationToken: cancellationToken);
        }

        return (keys, reads);
    }

    private static async Task VerifyConfirmedWritesAsync(ICache<long> reader, string[][] keys, CancellationToken token)
    {
        var expected = new Dictionary<string, long>(StringComparer.Ordinal);
        for (var index = 0; index < Batches * BatchSize; index += 2)
            expected.Add(keys[index % 3][index / 6], index);

        var verified = 0;
        foreach (var group in keys)
            for (var start = 0; start < group.Length; start += 100)
            {
                var batch = group[start..Math.Min(start + 100, group.Length)];
                var results = await reader.GetManyAsync(batch, token);
                _ = await Assert.That(results.Count).IsEqualTo(batch.Length);
                for (var i = 0; i < batch.Length; i++)
                {
                    var key = batch[i];
                    var item = results[i];
                    _ = await Assert.That(item.Succeeded).IsTrue().Because($"Readback failed for {key}: {item.Error}");
                    _ = await Assert.That(item.Result).IsEqualTo(new CacheValueResult<long>(true, expected[key])).Because($"Lost or stale write for {key}");
                    verified++;
                }
            }

        _ = await Assert.That(verified).IsEqualTo(Batches * BatchSize / 2);
        await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"mixed-load readback groups={keys.Length} verified={verified}".AsMemory(), token);
    }
}
