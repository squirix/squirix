using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests;

/// <summary>Checks renewal state during concurrent writes.</summary>
[ExecutionPriority(Priority.High)]
public sealed class DistributedRenewalQuorumTests : DistributedRenewalQuorumFixture
{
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

    private static Task SubmitMutationAsync(CacheWireClient client, string key, string operationId, bool remove, CancellationToken cancellationToken) => remove
        ? client.RemoveAsync(new RemoveAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId }, cancellationToken: cancellationToken)
        : client.SetDistributedAsync(
            new SetDistributedAsyncRequest { CacheName = CacheName, Key = key, OperationId = operationId, Value = new byte[] { 7 } },
            cancellationToken: cancellationToken);
}
