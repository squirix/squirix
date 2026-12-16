using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Lose a successful compare reply and retry after a target election while a neighboring slot stays fenced.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(120_000)]
    public Task CompareRetrySurvivesTargetElection(int replicas, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.CompareRetry, token);

    private sealed partial class ParallelSlots
    {
        private static class CompareRetry
        {
            private const string Applied = "source-cas";

            internal static async Task RunAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
                Authority metadata,
                (CursorHandoff.PendingBatch Held, CursorHandoff.PendingBatch Moving) batches,
                Keys[] keys,
                SlotRangeTrace model,
                (ParallelSlots Scenario, UpdateAsyncRequest Request) retry,
                CancellationToken token)
            {
                var moving = batches.Moving;
                var owner = moving.View.Slots!.Find(moving.Intent.Slot);
                var groups = (Source: owner.GroupId.ToString("N"), Target: moving.Intent.Target.ToString("N"));
                await retry.Scenario.FinishAsync(metadata, moving, model, keys, token);
                var pair = await CreateRace.FindAsync(cluster.Hosts, groups, null, token);
                var key = keys[0].Slot == moving.Intent.Slot ? keys[0] : keys[1];
                await VerifyActiveAsync(pair, key, owner.Epoch, "before", token);
                var successor = await retry.Scenario.ReplaceAsync(cluster.Hosts, cluster.Control, pair.Target, token);
                await VerifyRetryAsync(successor.Address, retry.Request, token);
                metadata = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token);
                await retry.Scenario.EvidenceAsync(metadata, "compare-replayed", keys, model, token);
                await retry.Scenario.FinishAsync(metadata, batches.Held, model, keys, token);
            }

            internal static async Task<UpdateAsyncRequest> LoseReplyAsync(Uri source, string key, CancellationToken token)
            {
                using var direct = CreateBinaryChannel(source);
                var observer = new CacheWireClient(direct);
                var seed = CreateWrite(key);
                _ = await observer.SetEntryAsync(seed, cancellationToken: token);
                var read = new GetEntryAsyncRequest { CacheName = seed.CacheName, Key = key };
                await using var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, source.Port), token);
                using var channel = CreateBinaryChannel(new UriBuilder(source) { Port = proxy.ListenEndPoint.Port }.Uri);
                var client = new CacheWireClient(channel);
                var before = await client.GetEntryAsync(read, cancellationToken: token);
                _ = await Assert.That(before.EntryVersion).IsNotNull();
                var request = new UpdateAsyncRequest
                {
                    CacheName = seed.CacheName,
                    Key = key,
                    OperationId = RpcOperationIdentity.New(),
                    ExpectedVersion = before.EntryVersion,
                    Entry = new CacheEntryWire { Value = new CacheValue { StringValue = Applied } },
                };

                proxy.Hold(ProxyDirection.UpstreamToClient);
                var pending = client.UpdateAsync(request, cancellationToken: token);
                await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
                _ = await Assert.That(pending.IsCompleted).IsFalse();
                var committed = await observer.GetEntryAsync(read, cancellationToken: token);
                _ = await Assert.That(committed.Entry?.Value?.StringValue).IsEqualTo(Applied);
                await proxy.PartitionAsync();
                var lost = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That(lost.StatusCode).IsEqualTo(FrameStatus.Unavailable);
                return request;
            }

            private static async Task VerifyRetryAsync(Uri successor, UpdateAsyncRequest request, CancellationToken token)
            {
                using var channel = CreateBinaryChannel(successor);
                var client = new CacheWireClient(channel);
                var read = new GetEntryAsyncRequest { CacheName = request.CacheName, Key = request.Key };
                var before = await client.GetEntryAsync(read, cancellationToken: token);
                _ = await Assert.That(before.Entry?.Value?.StringValue).IsEqualTo(Applied);
                _ = await Assert.That(before.EntryVersion).IsNotNull();
                _ = await Assert.That((await client.UpdateAsync(request, cancellationToken: token)).Updated).IsTrue();

                var original = request.Entry;
                request.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "changed" } };
                var mismatch = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                    client.UpdateAsync(request, cancellationToken: token), TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That((mismatch.StatusCode, mismatch.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ServerOpIdMismatchException.StableDetail));

                request.Entry = original;
                request.OperationId = RpcOperationIdentity.New();
                _ = await Assert.That((await client.UpdateAsync(request, cancellationToken: token)).Updated).IsFalse();
                var after = await client.GetEntryAsync(read, cancellationToken: token);
                _ = await Assert.That(after.Entry?.Value?.StringValue).IsEqualTo(Applied);
                _ = await Assert.That(after.EntryVersion).IsNotNull();
                _ = await Assert.That(after.EntryVersion.GetValueOrDefault().Span.SequenceEqual(before.EntryVersion.GetValueOrDefault().Span)).IsTrue();
            }
        }
    }
}
