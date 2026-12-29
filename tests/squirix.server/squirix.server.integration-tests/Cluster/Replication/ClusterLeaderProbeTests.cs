using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks election configuration and stable authority observations.</summary>
[ExecutionPriority(Priority.High)]
public sealed class ClusterLeaderProbeTests : ClusterLeaderProbeFixture
{
    /// <summary>The election timing of the start options reaches every node, each with its own jitter seed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ElectionTimingReachesEveryNode(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("probe-timing"), cancellationToken);

        var seeds = new ulong[Three.Length];
        for (var i = 0; i < Three.Length; i++)
        {
            var options = cluster[Three[i]].GetRequiredService<ElectionTimerOptions>();
            seeds[i] = options.JitterSeed;
            _ = await Assert.That((options.ElectionTimeout, options.HeartbeatInterval, options.MaxJitter, options.VoteRpcTimeout))
                            .IsEqualTo((Timing.ElectionTimeout, Timing.HeartbeatInterval, Timing.MaxJitter, Timing.VoteRpcTimeout));
        }

        _ = await Assert.That(seeds[0] != seeds[1] && seeds[1] != seeds[2] && seeds[0] != seeds[2]).IsTrue();
    }

    /// <summary>A start hook that registers its own election options wins over the election timing of the start options.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HookOverridesElectionTiming(CancellationToken cancellationToken)
    {
        var hook = new ElectionTimerOptions { ElectionTimeout = TimeSpan.FromSeconds(5) };
        var options = new IntegrationStartOptions
        {
            ExtraScope = "probe-hook",
            ElectionTiming = Timing,
            ServicesConfigure = services => services.AddSingleton(hook),
        };
        await using var cluster = await StartClusterAsync(Three[0], options, cancellationToken);

        _ = await Assert.That(cluster[Three[0]].GetRequiredService<ElectionTimerOptions>()).IsSameReferenceAs(hook);
    }

    /// <summary>
    /// A member started alone cannot elect a leader: the no-election watch refuses to start without one unless told not to require it, and
    /// then sees no node gain authority and no term rise.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NoElectionWatchWithoutLeader(CancellationToken cancellationToken)
    {
        await using var cluster = CreateCluster(
            [new ClusterNode(Three[0], GetNextHttpUri()), new ClusterNode(Three[1], GetNextHttpUri()), new ClusterNode(Three[2], GetNextHttpUri())]);
        _ = await cluster.StartNodeAsync(Three[1], Options("probe-no-leader"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);

        var refused = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            probe.AssertNoElectionAsync(Group, Timing.Round, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        await probe.AssertNoElectionAsync(Group, Timing.Round * 2, false, cancellationToken);

        _ = await Assert.That(refused.Message).Contains("No running node holds authority", StringComparison.Ordinal);
        _ = await Assert.That(probe.Ledger(Group).Terms).IsEqualTo(0);
    }

    /// <summary>
    /// With four nodes and three replicas, the probe tells the members of a group from the node outside it, and reads the leader that node
    /// learned from a hint.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ProbeTellsNonMemberFromMembers(CancellationToken cancellationToken)
    {
        const string outside = "node-d";
        ClusterNode[] topology = [new(Three[0], GetNextHttpUri()), new(Three[1], GetNextHttpUri()), new(Three[2], GetNextHttpUri()), new(outside, GetNextHttpUri())];
        await using var cluster = await StartClusterAsync(topology, Options("probe-non-member"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var (leader, term) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);

        var before = probe.TryGetLearnedLeader(outside, Group, out _);
        cluster[outside].GetRequiredService<IGroupLeaderTable>().Learn(Group, new LeaderRoute(leader, term));
        var after = probe.TryGetLearnedLeader(outside, Group, out var learned);

        _ = await Assert.That((probe.Serves(Three[0], Group), probe.Serves(Three[1], Group), probe.Serves(Three[2], Group), probe.Serves(outside, Group)))
                        .IsEqualTo((true, true, true, false));
        _ = await Assert.That((before, after, learned)).IsEqualTo((false, true, (leader, term)));
    }

    /// <summary>A group whose members all run keeps its leader and term over two election rounds.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QuietGroupRunsNoElection(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("probe-quiet"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);
        var leader = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);

        await probe.AssertNoElectionAsync(Group, Timing.Round * 2, cancellationToken);

        _ = await Assert.That(probe.Ledger(Group).Observe()).IsEqualTo(leader);
    }

    /// <summary>The stable leader the probe finds is the leader every member routes to, in its term.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StableLeaderIsFollowedByAll(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync(Three[0], Three[1], Three[2], Options("probe-stable"), cancellationToken);
        var probe = new ClusterLeaderProbe<IntegrationStartOptions>(cluster);

        var (leader, term) = await probe.WaitForStableLeaderAsync(Group, Three, Bound, cancellationToken);

        _ = await Assert.That(Three).Contains(leader);
        foreach (var node in Three)
        {
            _ = await Assert.That(cluster[node].GetRequiredService<IGroupLeaderTable>().TryGetLeader(Group, out var route)).IsTrue();
            _ = await Assert.That(route).IsEqualTo(new LeaderRoute(leader, term));
        }
    }
}
