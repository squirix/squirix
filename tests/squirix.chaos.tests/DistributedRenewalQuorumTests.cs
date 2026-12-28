using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ChaosTests.Cluster.Replication;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.ChaosTests;

/// <summary>Checks renewal safety across elections and quorum loss.</summary>
[ExecutionPriority(Priority.High)]
public sealed class DistributedRenewalQuorumTests : DistributedRenewalQuorumFixture
{
    /// <summary>A duplicate in the lost response window and a later retry after election share one renewal.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task DuplicateGetRenewsOnceAcrossElection(CancellationToken token)
    {
        var loss = new LostForwardResponseProbe();
        var clock = new ShiftableClock();
        var options = WipedCluster.Options(
            "renewal-duplicate",
            true,
            services: services =>
            {
                loss.Register(services);
                _ = services.RemoveAll<TimeProvider>().AddSingleton<TimeProvider>(clock);
            });
        await using var cluster = await StartClusterAsync(OwnerId, "node-b", "node-c", options, token);
        await WipedCluster.AwaitOwnerLeadsAsync(cluster, token);
        var owner = cluster[OwnerId];
        var key = owner.FindKeyOwnedBy(CacheName, OwnerId);
        using var ownerChannel = CreateBinaryChannel(owner.Uri);
        using var entryChannel = CreateBinaryChannel(cluster["node-b"].Uri);
        var client = new CacheWireClient(ownerChannel);
        var entry = new CacheWireClient(entryChannel);
        _ = await SeedAsync(client, key, token);
        var cacheKey = new CacheKey(CacheName, key);
        var cache = owner.GetRequiredService<ICacheOwner<StoredValue>>();
        var initial = cache.GetValueWithDeadline(cacheKey, token).ExpiresUtc;
        var log = WipedCluster.Log(owner, OwnerId);
        var before = (await log.GetStatusAsync(token)).CommitIndex;
        var (committed, release) = DelayResponse(loss, key, token);
        var request = new GetDistributedAsyncRequest { CacheName = CacheName, Key = key, OperationId = Guid.NewGuid().ToString("N") };
        clock.Advance(TimeSpan.FromSeconds(1));
        var pending = entry.GetDistributedAsync(request, cancellationToken: token);
        DateTime? renewed;
        try
        {
            await committed.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            renewed = cache.GetValueWithDeadline(cacheKey, token).ExpiresUtc;
            _ = await Assert.That(renewed > initial).IsTrue();
            clock.Advance(TimeSpan.FromSeconds(1));
            await DuplicateAsync(client, request, token);
            _ = await Assert.That(cache.GetValueWithDeadline(cacheKey, token).ExpiresUtc).IsEqualTo(renewed);
            _ = await Assert.That((await log.GetStatusAsync(token)).CommitIndex).IsEqualTo(before + 1);
        }
        finally
        {
            _ = release.TrySetResult();
        }

        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        await VerifyAfterElectionAsync(cluster, clock, request, cacheKey, renewed, token);
    }

    /// <summary>The minority refuses a sliding Get or Refresh without changing the deadline or appending a renewal.</summary>
    /// <param name="refresh">Whether to call Refresh rather than Get.</param>
    /// <param name="expired">Whether the entry reaches its deadline in the minority.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(true, true)]
    public async Task MinorityRefusesRenewal(bool refresh, bool expired, CancellationToken cancellationToken)
    {
        var clock = new ShiftableClock();
        var options = WipedCluster.Options(CacheName, true, services: services => services.RemoveAll<TimeProvider>().AddSingleton<TimeProvider>(clock));
        await using var cluster = await StartClusterAsync(OwnerId, "node-b", "node-c", options, cancellationToken);
        await WipedCluster.AwaitOwnerLeadsAsync(cluster, cancellationToken);
        var owner = cluster[OwnerId];
        var key = owner.FindKeyOwnedBy(CacheName, OwnerId);
        using var channel = CreateBinaryChannel(owner.Uri);
        var client = new CacheWireClient(channel);
        _ = await SeedAsync(client, key, cancellationToken);

        // Move past the stored millisecond so the next sliding read must renew.
        clock.Advance(TimeSpan.FromSeconds(1));
        var local = owner.GetRequiredService<ICacheOwner<StoredValue>>();
        var cacheKey = new CacheKey(CacheName, key);
        var original = local.GetValueWithDeadline(cacheKey, cancellationToken);
        _ = await Assert.That(original.Found).IsTrue();
        _ = await Assert.That(original.ExpiresUtc).IsNotNull();

        await cluster.StopNodeAsync("node-b");
        await cluster.StopNodeAsync("node-c");
        var log = WipedCluster.Log(owner, OwnerId);
        var before = await log.GetStatusAsync(cancellationToken);
        if (expired)
        {
            clock.Advance(TimeSpan.FromMinutes(2));
            var ownerNow = owner.GetRequiredService<TimeProvider>().GetUtcNow().UtcDateTime;
            _ = await Assert.That(ownerNow >= original.ExpiresUtc).IsTrue();
        }

        var attempt = AccessAsync(client, key, refresh, cancellationToken);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(attempt, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        var after = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That(after.CommitIndex).IsEqualTo(before.CommitIndex);
        if (!expired)
        {
            _ = await Assert.That(after.LastLogIndex).IsEqualTo(before.LastLogIndex);
            _ = await Assert.That(local.GetValueWithDeadline(cacheKey, cancellationToken).ExpiresUtc).IsEqualTo(original.ExpiresUtc);
        }
    }

    /// <summary>A renewal durably appended on the leader without follower acknowledgement has an unknown outcome.</summary>
    /// <param name="refresh">Whether to call Refresh rather than Get.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RenewalAfterLocalAppendCanBeUnknown(bool refresh, CancellationToken cancellationToken)
    {
        using var armed = new CancellationTokenSource();
        var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clock = new ShiftableClock();
        var gateway = ParkedAppendGateway.CreateConfigure(OwnerId, _ => armed.IsCancellationRequested, ParkAsync);
        gateway += services => services.RemoveAll<TimeProvider>().AddSingleton<TimeProvider>(clock);
        await using var cluster = await StartClusterAsync(OwnerId, "node-b", "node-c", WipedCluster.Options(CacheName, true, services: gateway), cancellationToken);
        await WipedCluster.AwaitOwnerLeadsAsync(cluster, cancellationToken);
        var owner = cluster[OwnerId];
        var key = owner.FindKeyOwnedBy(CacheName, OwnerId);
        using var channel = CreateBinaryChannel(owner.Uri);
        var client = new CacheWireClient(channel);
        _ = await SeedAsync(client, key, cancellationToken);

        // Move past the stored millisecond so the next sliding read must renew.
        clock.Advance(TimeSpan.FromSeconds(1));
        var log = WipedCluster.Log(owner, OwnerId);
        var before = await log.GetStatusAsync(cancellationToken);
        await armed.CancelAsync();
        try
        {
            var attempt = AccessAsync(client, key, refresh, cancellationToken);
            await parked.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(attempt, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
            _ = await Assert.That(error.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
            var after = await log.GetStatusAsync(cancellationToken);
            _ = await Assert.That(after.LastLogIndex).IsEqualTo(before.LastLogIndex + 1);
            _ = await Assert.That(after.CommitIndex).IsEqualTo(before.CommitIndex);
        }
        finally
        {
            _ = release.TrySetResult();
        }

        return;

        Task ParkAsync(CancellationToken token)
        {
            _ = parked.TrySetResult();
            return release.Task.WaitAsync(token);
        }
    }

    private static Task AccessAsync(CacheWireClient client, string key, bool refresh, CancellationToken cancellationToken)
    {
        var operationId = Guid.NewGuid().ToString("N");
        return refresh
            ? client.RefreshDistributedAsync(
                new RefreshDistributedAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId },
                cancellationToken: cancellationToken)
            : client.GetDistributedAsync(new GetDistributedAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId }, cancellationToken: cancellationToken);
    }

    private static (TaskCompletionSource Committed, TaskCompletionSource Release) DelayResponse(LostForwardResponseProbe loss, string key, CancellationToken token)
    {
        var committed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        loss.Lose(
            key,
            () =>
            {
                _ = committed.TrySetResult();
                return release.Task.WaitAsync(token);
            });
        return (committed, release);
    }

    private static async Task DuplicateAsync(CacheWireClient destination, GetDistributedAsyncRequest request, CancellationToken token)
    {
        var duplicate = destination.GetDistributedAsync(request, cancellationToken: token);
        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(duplicate, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
    }

    private static async Task VerifyAfterElectionAsync(
        TestCluster<IntegrationStartOptions> cluster,
        ShiftableClock clock,
        GetDistributedAsyncRequest request,
        CacheKey cacheKey,
        DateTime? renewed,
        CancellationToken token)
    {
        var ledger = new GroupAuthorityLedger<IntegrationStartOptions>(cluster, OwnerId, WipedCluster.Bound);
        await cluster.StopNodeAsync(OwnerId);
        var (next, _) = await ledger.LeaderAsync(["node-b", "node-c"], 0UL, "retry renewal on new leader", token);
        var elected = cluster[next];
        using var electedChannel = CreateBinaryChannel(elected.Uri);
        var electedLog = WipedCluster.Log(elected, OwnerId);
        var atElection = (await electedLog.GetStatusAsync(token)).CommitIndex;
        clock.Advance(TimeSpan.FromSeconds(1));
        await DuplicateAsync(new CacheWireClient(electedChannel), request, token);
        _ = await Assert.That((await electedLog.GetStatusAsync(token)).CommitIndex).IsEqualTo(atElection);
        _ = await Assert.That(elected.GetRequiredService<ICacheOwner<StoredValue>>().GetValueWithDeadline(cacheKey, token).ExpiresUtc).IsEqualTo(renewed);
    }
}
