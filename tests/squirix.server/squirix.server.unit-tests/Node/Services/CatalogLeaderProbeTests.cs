using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises discovery on a joining process while its local group log is busy.</summary>
public sealed class CatalogLeaderProbeTests : ServerUnitTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    /// <summary>A stalled metadata publish cannot hide a verified remote leader or supply missing authority.</summary>
    /// <param name="replicas">The number of group voters.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">The local voter log was not opened.</exception>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task LocalRecoveryUsesPeerBudget(int replicas, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-leader-probe");
        using var release = new ManualResetEventSlim(false);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var armed = 0;
        var hooks = IFollowerLogFaultHooks.Mock(MockBehavior.Strict);
        _ = hooks.OnFrameWritten();
        _ = hooks.OnFramesScheduling();
        _ = hooks.OnCommitAdvanced();
        _ = hooks.OnBeforeMemoryApply();
        _ = hooks.OnFlushed();
        _ = hooks.OnMetaPublishing().Callback(() =>
        {
            if (Volatile.Read(ref armed) == 0)
                return;

            _ = entered.TrySetResult();
            if (!release.Wait(Bound, token))
                throw new TimeoutException("The test did not release the local log.");
        });
        string[] voters = replicas == 3 ? ["joined", "n1", "n2"] : ["joined", "n1", "n2", "n3", "n4"];
        var plan = new CatalogGroupPlan(Guid.NewGuid(), Guid.NewGuid(), "joined", [.. voters]);
        var options = new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, FaultHooks = hooks.Object };
        var clock = new FakeTimeProvider();
        await SeededLogs.SeedGroupsAsync(directory, [plan.StorageId], token);
        await using var registry = new ReplicaGroupRegistry(directory, [plan.StorageId], replicas, ReplicaOwnerTestKit.Fingerprint, 1, NullLoggerFactory.Instance, options)
        {
            ElectionClock = clock,
        };
        await registry.OpenAsync(token);
        if (!registry.TryGetLog(plan.StorageId, out var log))
            throw new InvalidOperationException("The local voter log is missing.");

        var leaders = new ReplicaLeaderTable(registry, "joined", OwnerRouters.Locator(voters));
        var gateway = new ScriptedStatusGateway();
        var topology = new TopologyOptions([]) { NodeId = "joined", ReplicaCount = replicas };
        var observer = new CatalogLearnerProofObserver(registry, leaders, gateway, topology, clock);
        Volatile.Write(ref armed, 1);
        var publishing = Task.Run(() => log.ObserveTermAsync(3, token), token);
        try
        {
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            await VerifyObservationsAsync(observer, gateway, new CatalogGroupPlacement(plan, 1, null, 0), clock, token);
            _ = await Assert.That(publishing.IsCompleted).IsFalse();
        }
        finally
        {
            release.Set();
            _ = await publishing;
        }
    }

    private static async Task VerifyObservationsAsync(
        CatalogLearnerProofObserver observer,
        ScriptedStatusGateway gateway,
        CatalogGroupPlacement group,
        FakeTimeProvider clock,
        CancellationToken token)
    {
        var status = new ReplicaMemberStatus(GroupMemberState.Complete, true, ReplicaOwnerTestKit.Fingerprint, 1, string.Empty, 4) { Leads = true };
        gateway.Set("n1", in status);
        var reading = observer.ObserveLeaderAsync(group, token);
        _ = await Assert.That(reading.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1));
        var leader = await reading.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(leader).IsEqualTo(new LeaderRoute("n1", 4));

        gateway.Set("n1", status with { ConfigurationGeneration = 2 });
        var unverified = observer.ObserveLeaderAsync(group, token);
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(await unverified.WaitAsync(Bound, TimeProvider.System, token)).IsNull();

        using var parent = CancellationTokenSource.CreateLinkedTokenSource(token);
        var cancelled = observer.ObserveLeaderAsync(group, parent.Token);
        await parent.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(cancelled, Bound, TimeProvider.System, token);
    }
}
