using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.RegisterTestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Exceptions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.PerformanceTests.Cache.MultiNode.Failover;

/// <summary>
/// The leader of an RF=3 group stops thirty times in a row on a cluster with the product default election timing: after each stop the
/// survivors serve a write and a read through the SDK, the stopped node rejoins and catches up, and the time from the stop to the first success
/// is recorded as timing evidence. No acknowledged write is lost and no term has two leaders.
/// </summary>
[Explicit]
[Category("LeaderStop")]
public sealed class LeaderStopSeriesTests
{
    private const string CacheName = "leader-stop-series";

    /// <summary>The name of the evidence file the series writes.</summary>
    private const string EvidenceFile = "failover-leader-stop-series.json";

    /// <summary>The group under test, named after its owner; with three replicas every node is a member.</summary>
    private const string Group = "nodeA";

    /// <summary>The number of times a stop reads the leader again when another election changed it before the stop began.</summary>
    private const int MaxAttempts = 3;

    /// <summary>The number of leader stops in the series.</summary>
    private const int Stops = 30;

    /// <summary>Measures recovery under load with five voting replicas.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(1_200_000)]
    [NotInParallel]
    public Task FiveReplicaStopsRecordTimeline(CancellationToken cancellationToken) => RunSeriesAsync(nameof(FiveReplicaStopsRecordTimeline), 5, cancellationToken);

    /// <summary>
    /// Stops the current leader thirty times, restarting it and auditing the group log after each stop. The timing is written as evidence,
    /// measured both from the start of the stop and from the moment the stopped node was down; the 95th percentile of the second measure is
    /// held to its limit only on the controlled machine, elsewhere each stop is held to the recovery bound.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that represents the asynchronous test.</returns>
    [Test]
    [Timeout(1_200_000)]
    [NotInParallel]
    public Task LeaderStopSeriesRecordsTimeline(CancellationToken cancellationToken) => RunSeriesAsync(nameof(LeaderStopSeriesRecordsTimeline), 3, cancellationToken);

    /// <summary>Reads every register of every stop once more through the first node, which serves the group again after its last restart, and checks each history again.</summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="series">The history and the keys of each stop's workload.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes once every history passed.</returns>
    private static async Task AssertNothingLostAsync(HostedCluster cluster, List<(RegisterHistory History, string[] Keys)> series, CancellationToken cancellationToken)
    {
        var reader = await cluster.GetCacheAsync<long>(CacheName, Members(cluster)[0], cancellationToken);
        for (var i = 0; i < series.Count; i++)
        {
            var (history, keys) = series[i];
            await FailoverSteps.ReadFinalAsync(history, reader, keys, cancellationToken);
            var errors = await history.VerifyAsync(cancellationToken);
            _ = await Assert.That(errors).IsEmpty().Because(errors.Count == 0 ? string.Empty : $"stop {i + 1}: {history.Summary()}");
        }
    }

    private static bool HasNegativePhase(FailoverSample sample) => sample.LeaderLostMs < 0 || sample.TermRaisedMs < 0 || sample.NewLeaderMs < 0 || sample.ConvergedMs < 0;

    private static string[] Members(HostedCluster cluster) => cluster.Cluster.Topology.Count == 3 ? FailoverSteps.ThreeNodes : FailoverSteps.FiveNodes;

    private static double? PhaseMs(FailoverTimeline<ClusterStartOptions> timeline, FailoverPhase phase, long stopStarted) =>
        timeline.TimestampOf(phase) is { } at ? Stopwatch.GetElapsedTime(stopStarted, at).TotalMilliseconds : null;

    /// <summary>Builds the sample of a stop and asserts the recovery, the workload coverage after the election and the validity of the timeline.</summary>
    /// <param name="timeline">The timeline of the stop.</param>
    /// <param name="run">What the stop recorded.</param>
    /// <param name="stop">The position in the series, the leader that stopped with its term, and the survivors.</param>
    /// <param name="stopStarted">When the stop began, in <see cref="Stopwatch" /> ticks.</param>
    /// <param name="phases">Where the time of the stop went, as the host measured it; <see langword="null" /> when it did not report it.</param>
    /// <returns>The sample.</returns>
    private static async Task<FailoverSample> RecordAsync(
        FailoverTimeline<ClusterStartOptions> timeline,
        FailoverFault.FaultRun run,
        (int Iteration, string Former, ulong FormerTerm, string[] Survivors) stop,
        long stopStarted,
        NodeStopPhases? phases)
    {
        var history = run.Workload.History;
        var stopDuration = Stopwatch.GetElapsedTime(stopStarted, run.Down).TotalMilliseconds;
        var sample = new FailoverSample(
            stop.Iteration,
            stop.Former,
            run.Acked.NodeId,
            run.Acked.Term,
            run.Elapsed.TotalMilliseconds,
            stopDuration,
            run.Elapsed.TotalMilliseconds - stopDuration,
            PhaseMs(timeline, FailoverPhase.LeaderLost, stopStarted),
            PhaseMs(timeline, FailoverPhase.TermRaised, stopStarted),
            PhaseMs(timeline, FailoverPhase.NewLeader, stopStarted),
            PhaseMs(timeline, FailoverPhase.Converged, stopStarted),
            phases?.HostStopMs,
            phases?.DisposeMs,
            phases?.PersistenceReleaseMs,
            phases?.TotalMs,
            phases?.InFlightAtStop,
            phases?.LastRequestFinishedMs)
        {
            StopTimestamp = stopStarted,
        };
        try
        {
            _ = await Assert.That(run.Elapsed).IsLessThanOrEqualTo(FailoverSteps.RecoveryBound);
            _ = await Assert.That(run.Read).IsEqualTo(new CacheValueResult<long>(true, 1L));
            _ = await Assert.That(run.StoppedWhileAcked).IsTrue();
            _ = await Assert.That(run.Acked.Term).IsGreaterThan(stop.FormerTerm);
            _ = await Assert.That(stop.Survivors).Contains(run.Acked.NodeId);
            _ = await Assert.That(await history.VerifyAsync(CancellationToken.None)).IsEmpty();
            _ = await Assert.That(FailoverFault.CoversAfter(history, timeline.TimestampOf(FailoverPhase.NewLeader) ?? long.MaxValue)).IsTrue();
            _ = await Assert.That(sample.RecoverySinceDownMs).IsGreaterThanOrEqualTo(0);
            _ = await Assert.That(HasNegativePhase(sample)).IsFalse().Because("a phase was seen before the stop began");
        }
        catch (AssertionException)
        {
            Write(FailoverEvidence.Describe(sample) + Environment.NewLine + history.Summary() + timeline.Dump() + Eventually.Dump(run.Attempts));
            throw;
        }

        return sample;
    }

    private static async Task RunSeriesAsync(string testName, int replicas, CancellationToken cancellationToken)
    {
        // The product default timing, not the pull request tier, with a jitter seed fixed per test; the testkit mixes in each node.
        var timing = FailoverTiming.ProductDefaults(testName);
        var events = new ConcurrentQueue<(long At, string Sender, string Target, string Rpc, ulong Term)>();
        var members = replicas == 3 ? FailoverSteps.ThreeNodes : FailoverSteps.FiveNodes;
        var rounds = new ElectionRoundCounter
        {
            DropHints = string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_TEST_DROP_HINT"), "1", StringComparison.Ordinal),
            BroadcastMembers = string.Equals(Environment.GetEnvironmentVariable("SQUIRIX_TEST_BROADCAST_HINT"), "1", StringComparison.Ordinal) ? members : null,
            Observe = (group, sender, target, rpc, term) =>
            {
                if (string.Equals(group, Group, StringComparison.Ordinal))
                    events.Enqueue((Stopwatch.GetTimestamp(), sender, target, rpc, term));
            },
        };
        var options = new MultiNodeStartOptions { ReplicaCount = replicas, Failover = true, ElectionTiming = timing, TrackRequests = true, ServicesConfigure = (_, services) => rounds.Register(services) };
        await using var cluster = replicas == 3
            ? await HostedCluster.StartThreeNodeAsync(testName, options, true, cancellationToken)
            : await HostedCluster.StartFiveNodeAsync(testName, options, true, cancellationToken);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        _ = await probe.WaitForStableLeaderAsync(Group, Members(cluster), FailoverSteps.Bound, cancellationToken);

        var samples = new List<FailoverSample>(Stops);
        var series = new List<(RegisterHistory History, string[] Keys)>(Stops);
        FailoverTimingEvidence? evidence;
        var completed = false;
        try
        {
            for (var i = 1; i <= Stops; i++)
            {
                var (sample, history, keys) = await StopOnceAsync(cluster, probe, i, cancellationToken);
                var calls = new List<ElectionCall>();
                while (events.TryDequeue(out var call))
                {
                    var elapsed = Stopwatch.GetElapsedTime(sample.StopTimestamp, call.At).TotalMilliseconds;
                    if (elapsed >= 0 && elapsed <= sample.RecoveryFromStopStartMs)
                        calls.Add(new ElectionCall(elapsed, call.Sender, call.Target, call.Rpc, call.Term));
                }

                samples.Add(sample with { ElectionCalls = [.. calls] });
                series.Add((history, keys));
                Write($"stop {i}: recovery {sample.RecoverySinceDownMs:F0} ms");
            }

            await AssertNothingLostAsync(cluster, series, cancellationToken);
            completed = true;
        }
        finally
        {
            evidence = FailoverEvidence.Build(testName, timing, [.. samples], completed);
            await WriteEvidenceAsync(evidence, replicas == 3 ? EvidenceFile : "failover-leader-stop-series-rf5.json");
        }

        var (machine, enforced, reason) = FailoverEvidence.Gate();
        if (enforced)
        {
            _ = await Assert.That(FailoverEvidence.WithinLimit(machine, evidence.SinceDownP95Ms)).IsTrue().Because(
                $"p95 of the recovery since the node was down, {evidence.SinceDownP95Ms:F0} ms, must stay within {FailoverEvidence.P95Limit.TotalMilliseconds:F0} ms ({reason})");
        }
    }

    /// <summary>Stops the leader once, reading the leader again when another election changed it before the stop began.</summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="probe">The leader probe whose ledger checks election safety throughout.</param>
    /// <param name="iteration">The position in the series, from one.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The sample, and the history and the keys of the workload.</returns>
    /// <exception cref="InvalidOperationException">The leader changed before the stop in every attempt, or a step other than an assertion failed.</exception>
    private static async Task<(FailoverSample Sample, RegisterHistory History, string[] Keys)> StopOnceAsync(
        HostedCluster cluster,
        ClusterLeaderProbe<ClusterStartOptions> probe,
        int iteration,
        CancellationToken cancellationToken)
    {
        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            if (await StopWhenLeaderIsStableAsync(cluster, probe, (iteration, attempt), cancellationToken) is { } result)
                return result;
        }

        throw new InvalidOperationException($"Leader stop {iteration} found another leader than the one it read in each of {MaxAttempts} attempts.");
    }

    /// <summary>Stops the leader under a register workload, checks the recovery and the safety invariants, then restarts the node and waits until it caught up.</summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="probe">The leader probe whose ledger checks election safety throughout.</param>
    /// <param name="step">The position in the series, from one, and the attempt at it, from one; each attempt writes registers of its own.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The sample, and the history and the keys of the workload; <see langword="null" /> when the leader changed before the stop began and nothing was stopped.</returns>
    /// <exception cref="InvalidOperationException">A step other than an assertion failed; the message carries the failover timeline.</exception>
    private static async Task<(FailoverSample Sample, RegisterHistory History, string[] Keys)?> StopWhenLeaderIsStableAsync(
        HostedCluster cluster,
        ClusterLeaderProbe<ClusterStartOptions> probe,
        (int Iteration, int Attempt) step,
        CancellationToken cancellationToken)
    {
        var iteration = step.Iteration;
        var (former, formerTerm) = await probe.WaitForStableLeaderAsync(Group, Members(cluster), FailoverSteps.Bound, cancellationToken);
        var survivors = FailoverSteps.Except(Members(cluster), former);
        var timeline = FailoverTimeline<ClusterStartOptions>.Start(cluster.Cluster, Group);
        var clients = cluster.ClientCount;
        await using (timeline)
        {
            try
            {
                var stopStarted = 0L;
                var stale = false;

                var scene = new FailoverFault.Scene(
                    cluster,
                    probe,
                    timeline,
                    CacheName,
                    Group,
                    cluster.Cluster.Topology.Count == 3 ? KeyOwnerHelper.ThreeNode : KeyOwnerHelper.FiveNode);
                var fault = (former, $"stop {iteration}: leader {former} stops", (Func<HostedCluster, string, ValueTask>?)StopLeaderAsync);
                FailoverFault.FaultRun run;
                try
                {
                    run = await FailoverFault.RunAsync(scene, survivors, FailoverSteps.AttemptPrefix($"stop{iteration}", step.Attempt), fault, cancellationToken);
                }
                catch (InvalidOperationException) when (stale)
                {
                    await cluster.DisposeClientsAfterAsync(clients);
                    return null;
                }

                _ = await probe.WaitForStableLeaderAsync(Group, survivors, FailoverSteps.Bound, cancellationToken);
                await probe.Ledger(Group).UntilAsync(timeline, static t => t.TimestampOf(FailoverPhase.Converged) != null, "the timeline sees the survivors converge", cancellationToken);
                await FailoverSteps.ReadFinalAsync(run.Workload.History, run.Reader, run.Keys, cancellationToken);

                var history = run.Workload.History;
                var sample = await RecordAsync(timeline, run, (iteration, former, formerTerm, survivors), stopStarted, cluster.Cluster.LastStopOf(former));

                await cluster.DisposeClientsAfterAsync(clients);
                await cluster.RestartNodeAsync(former, cancellationToken);
                _ = await probe.WaitForStableLeaderAsync(Group, Members(cluster), FailoverSteps.Bound, cancellationToken);
                _ = await GroupLogAudit.RunAsync(cluster.Cluster, Group, Members(cluster), FailoverSteps.Bound, cancellationToken);
                return (sample, history, run.Keys);

                ValueTask StopLeaderAsync(HostedCluster stopped, string nodeId)
                {
                    stopStarted = Stopwatch.GetTimestamp();
                    stale = timeline.Baseline != (former, formerTerm) || probe.Ledger(Group).Observe(Members(cluster)) != (former, formerTerm);
                    return stale ? throw new InvalidOperationException($"The leader of {Group} changed before the stop began.") : stopped.StopNodeAsync(nodeId);
                }
            }
            catch (Exception exception) when (exception is not AssertionException)
            {
                throw new InvalidOperationException($"Leader stop {iteration} failed: {exception.Message}{Environment.NewLine}{timeline.Dump()}", exception);
            }
        }
    }

    private static void Write(string line) => TestContext.Current?.Output.WriteLine(line);

    /// <summary>Writes the evidence file and reports where; a write that fails is reported to the test output and does not replace the failure of the test.</summary>
    /// <param name="evidence">The evidence.</param>
    /// <param name="fileName">The evidence file for the measured replica count.</param>
    /// <returns>A task that completes once the file is written or the failure is reported.</returns>
    private static async Task WriteEvidenceAsync(FailoverTimingEvidence evidence, string fileName)
    {
        try
        {
            var path = await FailoverEvidence.WriteAsync(evidence, fileName, CancellationToken.None);
            Write(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Timing evidence of {evidence.Samples.Length} stops: from stop start p50 {evidence.FromStopStartP50Ms:F0} ms, p95 {evidence.FromStopStartP95Ms:F0} ms; since down p50 {evidence.SinceDownP50Ms:F0} ms, p95 {evidence.SinceDownP95Ms:F0} ms ({evidence.Gate}): {path}"));
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException)
        {
            Write($"The timing evidence could not be written to {FailoverEvidence.EvidenceDirectory()}: {exception.Message}");
        }
    }
}
