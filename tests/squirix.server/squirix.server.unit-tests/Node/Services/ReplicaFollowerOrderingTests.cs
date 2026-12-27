using System;
using System.Collections.Concurrent;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>An RF=3 group owner hands each follower its entries in log order, whatever the other follower does.</summary>
public sealed class ReplicaFollowerOrderingTests : IsolatedStorageTestBase
{
    private const string GroupId = "n1";

    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    /// <summary>Disposing the owner cancels the append a follower never answered and returns, instead of leaving the call parked.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeClosesFollowerSenders(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(cancellationToken);
        var gateway = new FollowerLogRoutingGateway(followers.Logs);
        await using var registry = await OpenRegistryAsync(Path.Join(Dir, "owner"), cancellationToken);
        var committer = CreateCommitter(registry, gateway);
        try
        {
            gateway.ParkNext("n3");
            await committer.CommitSetAsync(NewOperationId(), "cache", "k1", Entry("k1"), cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            await gateway.Parked.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            await committer.DisposeAsync().AsTask().WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            await gateway.ParkCanceled.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
        }
        finally
        {
            gateway.Release();
            await committer.DisposeAsync();
        }
    }

    /// <summary>
    /// An in-process restart of the coordinator, after a write failed at its local append, delivers the appends still queued for a slow
    /// follower before the new pipeline sends it anything, so the follower stays in step without a refusal.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QueuedAppendsSurviveRestart(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(cancellationToken);
        var gateway = new FollowerLogRoutingGateway(followers.Logs);
        using var hooks = new StallableFollowerLogFaultHooks();
        await using var registry = await OpenRegistryAsync(
            Path.Join(Dir, "owner"),
            new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, FaultHooks = hooks },
            cancellationToken);
        await using var committer = CreateCommitter(registry, gateway);
        try
        {
            gateway.ParkNext("n3");
            await committer.CommitSetAsync(NewOperationId(), "cache", "k1", Entry("k1"), cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            await gateway.Parked.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            await committer.CommitSetAsync(NewOperationId(), "cache", "k2", Entry("k2"), cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            // The next write fails at its local append before the frames are scheduled, with an ObjectDisposedException as a drained
            // registry throws it. Nothing reached the storage, so the failure is definite: it does not latch the log (the log was closed,
            // not the storage failed), and it drops the started state: the write after it restarts the coordinator. A refusal or a stale
            // term would end the leadership instead, and a failure after the frames were handed to the storage would latch the log.
            hooks.FailNextFrameScheduling(new ObjectDisposedException("Injected frame scheduling failure."));
            var failing = committer.CommitSetAsync(NewOperationId(), "cache", "k3", Entry("k3"), cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(failing, HangGuard, TimeProvider.System, cancellationToken);

            var restarting = committer.CommitSetAsync(NewOperationId(), "cache", "k4", Entry("k4"), cancellationToken);
            gateway.Release();
            await restarting.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            var last = (await StatusAsync(registry, cancellationToken)).LastLogIndex;
            await gateway.AppendedAsync("n3", last).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            _ = await Assert.That(gateway.Refusals.IsEmpty).IsTrue();
            _ = await Assert.That((await followers.Logs["n3"].GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(last);
        }
        finally
        {
            gateway.Release();
            hooks.Release();
        }
    }

    /// <summary>A follower that does not answer never holds up a commit: the other follower makes the majority.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SlowFollowerDoesNotDelayMajority(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(cancellationToken);
        var gateway = new FollowerLogRoutingGateway(followers.Logs);
        await using var registry = await OpenRegistryAsync(Path.Join(Dir, "owner"), cancellationToken);
        await using var committer = CreateCommitter(registry, gateway);
        try
        {
            gateway.ParkNext("n3");
            for (var i = 1; i <= 3; i++)
            {
                var key = $"k{i}";
                await committer.CommitSetAsync(NewOperationId(), "cache", key, Entry(key), cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            }

            _ = await Assert.That((await followers.Logs["n2"].GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(3UL);
            _ = await Assert.That((await followers.Logs["n3"].GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(0UL);
        }
        finally
        {
            gateway.Release();
        }
    }

    /// <summary>
    /// A follower whose append of entry N is slow is not sent entry N+1 before it answers, so it ends holding both without refusing
    /// either, while the group commits both at the majority of the other follower.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SlowFollowerGetsAppendsInOrder(CancellationToken cancellationToken)
    {
        await using var followers = await OpenFollowersAsync(cancellationToken);
        var gateway = new FollowerLogRoutingGateway(followers.Logs);
        await using var registry = await OpenRegistryAsync(Path.Join(Dir, "owner"), cancellationToken);
        await using var committer = CreateCommitter(registry, gateway, HangGuard);
        try
        {
            await committer.CommitSetAsync(NewOperationId(), "cache", "k1", Entry("k1"), cancellationToken);
            await gateway.AppendedAsync("n3", 1).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            gateway.ParkNext("n3");
            await committer.CommitSetAsync(NewOperationId(), "cache", "k2", Entry("k2"), cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            await gateway.Parked.WaitAsync(HangGuard, TimeProvider.System, cancellationToken);
            await committer.CommitSetAsync(NewOperationId(), "cache", "k3", Entry("k3"), cancellationToken).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            var overtaken = 0;
            foreach (var arrival in gateway.Arrivals)
            {
                if (string.Equals(arrival.Node, "n3", StringComparison.Ordinal) && arrival.LastIndex >= 3)
                    overtaken++;
            }

            _ = await Assert.That(overtaken).IsEqualTo(0);

            gateway.Release();
            await gateway.AppendedAsync("n3", 3).WaitAsync(HangGuard, TimeProvider.System, cancellationToken);

            _ = await Assert.That(gateway.Refusals.IsEmpty).IsTrue();
            _ = await Assert.That((await followers.Logs["n3"].GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(3UL);
        }
        finally
        {
            gateway.Release();
        }
    }

    private async Task<Followers> OpenFollowersAsync(CancellationToken cancellationToken)
    {
        var followers = new Followers();
        try
        {
            foreach (var node in new[] { "n2", "n3" })
            {
                var log = new FollowerLog(Path.Join(Dir, node), GroupId, GroupComposition.Create(GroupId), NullLogger<FollowerLog>.Instance, TimeProvider.System);
                followers.Logs[node] = log;
                await log.OpenSeededAsync(cancellationToken);
            }
        }
        catch
        {
            await followers.DisposeAsync();
            throw;
        }

        return followers;
    }

    /// <summary>The follower logs of the group, disposed together.</summary>
    private sealed class Followers : IAsyncDisposable
    {
        internal ConcurrentDictionary<string, FollowerLog> Logs { get; } = new(StringComparer.Ordinal);

        public async ValueTask DisposeAsync()
        {
            foreach (var (_, log) in Logs)
                await log.DisposeAsync();
        }
    }
}
