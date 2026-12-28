using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Checks leader observations across clock skew, partitions and stops.</summary>
[ExecutionPriority(Priority.High)]
public sealed class ClusterLeaderProbeTests : ClusterLeaderProbeFixture
{
    /// <summary>The no-election watch fails as soon as the majority elects a new leader after the leader is cut off.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task NoElectionWatchSeesElection(CancellationToken cancellationToken)
    {
        await using var fabric = new PartitionFabric();
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("probe-watch", fabric), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (leader, _) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);

        var watch = probe.AssertNoElectionAsync(Group, Bound, cancellationToken);
        await fabric.IsolateAsync(leader);
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(watch, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(failure.Message).Contains($"group {Group} keeps leader {leader}", StringComparison.Ordinal);
    }

    /// <summary>Nodes whose wall clocks run thirty seconds apart still elect one leader that every member follows.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task SkewedClocksStillElectLeader(CancellationToken cancellationToken)
    {
        TimeSpan[] offsets = [TimeSpan.FromSeconds(-30), TimeSpan.Zero, TimeSpan.FromSeconds(30)];
        await using var cluster = CreateCluster(
            [new ClusterNode(Three[0], GetNextHttpUri()), new ClusterNode(Three[1], GetNextHttpUri()), new ClusterNode(Three[2], GetNextHttpUri())]);
        for (var i = 0; i < Three.Length; i++)
            _ = await cluster.StartNodeAsync(Three[i], Skewed(offsets[i]), cancellationToken);

        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (leader, _) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);

        _ = await Assert.That(Three).Contains(leader);
        for (var i = 0; i < Three.Length; i++)
        {
            var clock = await Assert.That(cluster[Three[i]].GetRequiredService<TimeProvider>()).IsTypeOf<SkewedTimeProvider>();
            _ = await Assert.That(clock!.Offset).IsEqualTo(offsets[i]);
        }
    }

    /// <summary>
    /// A stopped leader is replaced, and the timeline records the loss, the later term, the new leader and convergence in order, at
    /// timestamps of the system monotonic clock.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task StoppedLeaderTimelineIsOrdered(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("probe-timeline"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (former, formerTerm) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);

        var before = TimeProvider.System.GetTimestamp();
        var timeline = FailoverTimeline<IntegrationStartOptions>.Start(cluster, Group);
        await using (timeline)
        {
            timeline.Mark("the leader stops");
            await cluster.StopNodeAsync(former);
            var survivors = Array.FindAll(Three, id => !string.Equals(id, former, StringComparison.Ordinal));
            _ = await probe.WaitForNewLeaderAsync(Group, formerTerm, Bound, cancellationToken);
            _ = await probe.WaitForStableLeaderAsync(Group, survivors, Bound, cancellationToken);
            await timeline.WaitUntilAsync(static t => t[FailoverPhase.Converged] != null, Bound, TimeProvider.System, cancellationToken);
        }

        var dump = timeline.Dump();
        var lost = timeline[FailoverPhase.LeaderLost] ?? TimeSpan.MaxValue;
        var raised = timeline[FailoverPhase.TermRaised] ?? TimeSpan.MaxValue;
        var elected = timeline[FailoverPhase.NewLeader] ?? TimeSpan.MaxValue;
        var converged = timeline[FailoverPhase.Converged] ?? TimeSpan.MaxValue;
        _ = await Assert.That(timeline.Baseline).IsEqualTo((former, formerTerm)).Because(dump);
        _ = await Assert.That(timeline.NewLeader.Term).IsGreaterThan(formerTerm).Because(dump);
        _ = await Assert.That(lost <= elected && raised <= elected && elected <= converged).IsTrue().Because(dump);
        _ = await Assert.That(timeline.TimestampOf(FailoverPhase.NewLeader) ?? 0L).IsBetween(before, TimeProvider.System.GetTimestamp()).Because(dump);
    }

    private static IntegrationStartOptions Skewed(TimeSpan offset) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        ExtraScope = "probe-skew",
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        ElectionTiming = Timing,
        TimeProvider = new SkewedTimeProvider(offset),
    };
}
