using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests;

/// <summary>Exercises distributed renewal when the owner cannot confirm a majority.</summary>
[ExecutionPriority(Priority.High)]
public sealed class DistributedRenewalQuorumTests : NodeIntegrationTestBase
{
    private const string CacheName = "renewal-quorum";
    private const string OwnerId = "node-a";

    /// <summary>A write submitted during an in-flight renewal wins after the renewal and preserves its own state.</summary>
    /// <param name="remove">Whether the competing mutation removes the key.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ConcurrentMutationDoesNotMixRenewalState(bool remove, CancellationToken cancellationToken)
    {
        var firstAppend = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var armed = new CancellationTokenSource();
        var clock = new ShiftableClock();
        var gateway = ParkedAppendGateway.CreateConfigure(OwnerId, _ => armed.IsCancellationRequested, ParkAsync);
        gateway += services => services.RemoveAll<TimeProvider>().AddSingleton<TimeProvider>(clock);
        await using var cluster = await StartClusterAsync(OwnerId, "node-b", "node-c", WipedCluster.Options("renewal-race", true, services: gateway), cancellationToken);
        await WipedCluster.AwaitOwnerLeadsAsync(cluster, cancellationToken);
        var owner = cluster[OwnerId];
        var key = owner.FindKeyOwnedBy(CacheName, OwnerId);
        using var channel = CreateBinaryChannel(owner.Uri);
        var client = new CacheWireClient(channel);
        _ = await SeedAsync(client, key, cancellationToken);

        // Move past the stored millisecond so the next sliding read must renew.
        clock.Advance(TimeSpan.FromSeconds(1));
        var log = WipedCluster.Log(owner, OwnerId);
        var before = (await log.GetStatusAsync(cancellationToken)).CommitIndex;
        await armed.CancelAsync();
        Task mutation;
        var access = new GetDistributedAsyncRequest { CacheName = CacheName, Key = key, OperationId = Guid.NewGuid().ToString("N") };
        var competingId = Guid.NewGuid().ToString("N");
        var pending = client.GetDistributedAsync(access, cancellationToken: cancellationToken);
        try
        {
            await firstAppend.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
            mutation = SubmitMutationAsync(client, key, competingId, remove, cancellationToken);
            var queue = owner.GetRequiredService<ReplicaGroupCommitters>().For(OwnerId).Combiner;
            await (Queue: queue, OperationId: competingId).WaitUntilValueAsync(
                static (state, _) => ValueTask.FromResult(string.Equals(state.Queue.PeekLive()?.OperationId, state.OperationId, StringComparison.Ordinal)),
                TimeSpan.FromSeconds(10),
                cancellationToken);
        }
        finally
        {
            _ = release.TrySetResult();
        }

        var original = await pending;
        await mutation;
        await AssertMutationOrderAsync(log, before, access.OperationId, competingId, cancellationToken);
        await AssertFinalStateAsync(client, access, original, remove, cancellationToken);
        return;

        Task ParkAsync(CancellationToken token)
        {
            _ = firstAppend.TrySetResult();
            return release.Task.WaitAsync(token);
        }
    }

    /// <summary>A duplicate in the lost response window and a later retry after election share one renewal.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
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

    private static async Task AssertFinalStateAsync(
        CacheWireClient client,
        GetDistributedAsyncRequest access,
        GetDistributedAsyncResponse original,
        bool remove,
        CancellationToken cancellationToken)
    {
        _ = await Assert.That(original.Found).IsTrue();
        _ = await Assert.That(original.Value.Span.SequenceEqual(new byte[] { 0, 255 })).IsTrue();
        var duplicate = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            client.GetDistributedAsync(access, cancellationToken: cancellationToken),
            TimeSpan.FromSeconds(10),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(duplicate.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(duplicate.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
        access.OperationId = Guid.NewGuid().ToString("N");
        var replay = await client.GetDistributedAsync(access, cancellationToken: cancellationToken);
        _ = await Assert.That(replay.Found).IsEqualTo(!remove);
        _ = await Assert.That(replay.Value.Span.SequenceEqual(remove ? [] : new byte[] { 7 })).IsTrue();
    }

    private static async Task AssertMutationOrderAsync(IFollowerLog log, ulong before, string readId, string mutationId, CancellationToken cancellationToken)
    {
        var entries = await log.GetCommittedEntriesAsync(before, 2, cancellationToken);
        _ = await Assert.That(entries.Count).IsEqualTo(2);
        var renewal = await Assert.That(ReplicaLogCodec.DecodeBorrowed(entries[0].Payload)).IsNotNull();
        _ = await Assert.That(renewal.OperationId).IsEqualTo(readId);
        _ = await Assert.That(renewal.MutationKind).IsEqualTo(ReplicaMutationKinds.DistributedGet);
        _ = await Assert.That(renewal.OutcomePayload.Length).IsEqualTo(5);
        _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(entries[1].Payload)?.OperationId).IsEqualTo(mutationId);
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

    private static Task<SetAsyncResponse> SeedAsync(CacheWireClient client, string key, CancellationToken cancellationToken)
    {
        var set = new SetDistributedAsyncRequest
        {
            CacheName = CacheName,
            Key = key,
            Value = new byte[] { 0, 255 },
            SlidingTicks = TimeSpan.FromMinutes(2).Ticks,
            OperationId = Guid.NewGuid().ToString("N"),
        };
        return client.SetDistributedAsync(set, cancellationToken: cancellationToken);
    }

    private static Task SubmitMutationAsync(CacheWireClient client, string key, string operationId, bool remove, CancellationToken cancellationToken) => remove
        ? client.RemoveAsync(new RemoveAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId }, cancellationToken: cancellationToken)
        : client.SetDistributedAsync(
            new SetDistributedAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId, Value = new byte[] { 7 } },
            cancellationToken: cancellationToken);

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

    private sealed class ShiftableClock : TimeProvider
    {
        private long _offset;

        public override DateTimeOffset GetUtcNow() => System.GetUtcNow().AddTicks(Interlocked.Read(ref _offset));

        internal void Advance(TimeSpan amount) => _ = Interlocked.Add(ref _offset, amount.Ticks);
    }
}
