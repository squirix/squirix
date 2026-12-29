using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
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

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Arrival order of concurrent leader appends at <see cref="ReplicaFollower" />.</summary>
public sealed class ReplicaFollowerOrderTests : ServerUnitTestBase
{
    private const string GroupId = "n1";

    private static readonly byte[] Fingerprint = [9, 8, 7];

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Appends queued behind a long gate holder are applied in arrival order instead of one being refused as a gap.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QueuedAppendsKeepArrivalOrder(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-follower-order");
        using var hooks = new StallableFollowerLogFaultHooks();
        await SeededLogs.SeedGroupsAsync(dir, [GroupId], cancellationToken);
        await using var registry = new ReplicaGroupRegistry(dir, [GroupId], 1, Fingerprint, 1, NullLoggerFactory.Instance, new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, FaultHooks = hooks }) { ElectionClock = TimeProvider.System };
        await registry.OpenAsync(cancellationToken);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());

        hooks.StallNextFrameWrite();
        var first = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(1, 0), cancellationToken);
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        }
        catch
        {
            hooks.Release();
            throw;
        }

        var second = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(2, 1), cancellationToken);
        var third = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(3, 2), cancellationToken);
        hooks.Release();

        var results = await Task.WhenAll(first, second, third).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

        _ = await Assert.That(results[0].Success).IsTrue();
        _ = await Assert.That(results[1].Success).IsTrue().Because($"second refused with '{results[1].RefusalCode}'");
        _ = await Assert.That(results[2].Success).IsTrue().Because($"third refused with '{results[2].RefusalCode}'");
        _ = await Assert.That(results[2].LastLogIndex).IsEqualTo(3UL);
    }

    /// <summary>Only the known leader of a validated in-flight write can extend contact before flush.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ContactDuringFlushRequiresSameAppend(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-follower-contact");
        using var hooks = new StallableFollowerLogFaultHooks();
        await SeededLogs.SeedGroupsAsync(dir, [GroupId], token);
        var clock = new FakeTimeProvider();
        var options = new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, FaultHooks = hooks };
        await using var registry = new ReplicaGroupRegistry(dir, [GroupId], 3, Fingerprint, 1, NullLoggerFactory.Instance, options) { ElectionClock = clock };
        await registry.OpenAsync(token);
        var state = registry.StateFor(GroupId);
        state.SetElectionDriven(true);
        var follower = new ReplicaFollower(registry, TestDoubles.CreateReplicaMembers());
        var voters = ReplicaVotingConfiguration.Stable(3);
        var voting = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n3"], in voters);
        var other = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n4"], in voters);
        var first = await follower.AppendAsync(GroupId, Fingerprint, 1, Batch(1, 0), token);
        _ = await Assert.That(first.Success).IsTrue();
        _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(0UL);
        hooks.StallNextFrameWrite();
        var pending = follower.AppendAsync(GroupId, Fingerprint, 1, Batch(2, 1) with { EffectiveVoting = voting }, token);
        try
        {
            await hooks.Entered.WaitAsync(HangGuard, TimeProvider.System, token);
            clock.Advance(state.Options.ElectionTimeout / 2);
            _ = await Assert.That(follower.RenewContact(GroupId, "n2", 1, voting)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 2, voting)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, other)).IsEqualTo(0UL);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(1UL);
            clock.Advance(state.Options.ElectionTimeout / 2);
            _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsTrue();
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            clock.Advance(state.Options.ElectionTimeout);
            _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(0UL);
            _ = await Assert.That(state.HasRecentLeaderContact(state.Options.ElectionTimeout)).IsFalse();
        }
        finally
        {
            hooks.Release();
        }

        _ = await Assert.That((await pending).Success).IsTrue();
        _ = await Assert.That(follower.RenewContact(GroupId, GroupId, 1, voting)).IsEqualTo(0UL);
    }

    private static FollowerBatch Batch(ulong logIndex, ulong prevIndex)
    {
        var record = new ReplicaLogRecord(
            logIndex,
            1,
            $"op-{logIndex}",
            "cache",
            new byte[] { 1 },
            "user-mutation",
            "cache",
            Encoding.UTF8.GetBytes("k"),
            "set",
            Encoding.UTF8.GetBytes("v"),
            ReadOnlyMemory<byte>.Empty,
            0,
            0,
            0);
        return new FollowerBatch([FollowerLogEntry.Of(in record)], "n1", 1, prevIndex, prevIndex == 0 ? 0UL : 1UL, 0);
    }
}
