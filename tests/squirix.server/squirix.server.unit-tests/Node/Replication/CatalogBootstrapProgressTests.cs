using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Step = Squirix.Server.Node.Services.CatalogBootstrapProgress.Step;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Verifies startup wakeups and mandatory backoff independently of election timing.</summary>
public sealed class CatalogBootstrapProgressTests
{
    private static readonly Guid Cluster = Guid.NewGuid();
    private static readonly GenesisManifest Pair = RangeHostingManifest.Create(Cluster, [Node("n1"), Node("n2"), Node("n3")], 2);
    private static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan WakeGuard = TimeSpan.FromSeconds(5);

    /// <summary>Neither queued nor concurrent leader notifications can bypass a mandatory pause.</summary>
    /// <param name="retry">Whether the worker must back off after a rejected proposal.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MandatoryPauseIgnoresHints(bool retry, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var state = BeforePublication();
        var progress = new CatalogBootstrapProgress(() => state);
        progress.OnLeaderEntry();
        if (!retry)
        {
            for (var i = 0; i < 7; i++)
            {
                var next = progress.WaitAsync(Step.Advanced, Interval, clock, token);
                _ = await Assert.That(next.IsCompletedSuccessfully).IsTrue();
                await next;
            }
        }

        var pause = progress.WaitAsync(retry ? Step.Retry : Step.Advanced, Interval, clock, token);
        progress.OnLeaderEntry();
        _ = await Assert.That(pause.IsCompleted).IsFalse();
        clock.Advance(Interval);
        await pause.WaitAsync(WakeGuard, TimeProvider.System, token);
    }

    /// <summary>A revision alone cannot wake a follower, but a newly declared group must do so.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task OnlyDeclarationsWakeFollowers(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var state = BeforePublication();
        var members = state.Membership!;
        var unchanged = state with { Revision = 2 };
        var groups = new CatalogGroupDirectory([], members, 1).Declare(RangeGroupAdmission.Initial(Pair)[0], members, 3);
        var progress = new CatalogBootstrapProgress(() => state);
        progress.OnCatalogPublished(state, unchanged);
        var wait = progress.WaitAsync(Step.Waiting, Interval, clock, token);
        _ = await Assert.That(wait.IsCompleted).IsFalse();
        progress.OnCatalogPublished(unchanged, unchanged with { Revision = 3, Groups = groups });
        await wait.WaitAsync(WakeGuard, TimeProvider.System, token);
    }

    /// <summary>Data leader entries wake bootstrap only until the initial map is published.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LeaderWakeEndsAtPublication(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var state = BeforePublication();
        var progress = new CatalogBootstrapProgress(() => state);
        progress.OnLeaderEntry();
        await progress.WaitAsync(Step.Waiting, Interval, clock, token).WaitAsync(WakeGuard, TimeProvider.System, token);
        var plans = RangeGroupAdmission.Initial(Pair);
        var first = RangeInitialPlacement.Route(RangeGroupAllocation.InitialRangeId(Cluster, 0), plans[0].GroupId, 0, 2);
        var second = RangeInitialPlacement.Route(RangeGroupAllocation.InitialRangeId(Cluster, 1), plans[1].GroupId, 1, 2);
        state = state with { Revision = 6, Ranges = state.Ranges! with { Revision = 6, Routes = [first, second] } };
        progress.OnLeaderEntry();
        var wait = progress.WaitAsync(Step.Waiting, Interval, clock, token);
        _ = await Assert.That(wait.IsCompleted).IsFalse();
        clock.Advance(Interval);
        await wait.WaitAsync(WakeGuard, TimeProvider.System, token);
    }

    private static CatalogCheckpoint BeforePublication()
    {
        var policy = new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1);
        return new CatalogCheckpoint(Cluster, 1, CatalogMembership.Bootstrap(Pair, 1))
        {
            Ranges = new RangeCatalogState(0, [], new RangeCatalogMetadata(policy, [], [], [])),
        };
    }

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Guid.NewGuid(),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));
}
