using System;
using System.Linq;
using System.Net;
using System.Text;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Keep conditional results, atomic deletes, isolated expiry and scan revisions across both ownership changes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(120_000)]
    public Task RangeTrafficSurvivesRoundTrip(CancellationToken token) =>
        RunHandoffAsync(default, token, probe: Traffic.VerifyAsync);


    /// <summary>Use real encoded values and receipts to locate the first byte-limited frontier.</summary>
    /// <param name="payloadKiB">Encoded entry payload size before framing and receipts.</param>
    /// <param name="expected">Exact number of tuples in the first batch.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(1024, 6)]
    [Arguments(1000, 7)]
    [Timeout(90_000)]
    public Task RangePlannerBoundsEncodedValues(int payloadKiB, int expected, CancellationToken token) =>
        RunHandoffAsync(default, token, probe: (nodes, _, stopping) => Traffic.PlanAsync(nodes, payloadKiB, expected, stopping));

    private static class Traffic
    {
        private const string IsolatedCache = "isolated";


        internal static async Task PlanAsync((ServerApplication App, Uri Address)[] nodes, int payloadKiB, int expected, CancellationToken token)
        {
            const string cache = "byte-plan";
            var catalog = nodes[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var route = view.Ranges!.Routes.First();
            var target = Other(view.Groups!, route.Owner);
            var owner = await FindLeaderAsync(nodes, route.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(owner, view.Revision, token);
            var services = owner.App.Services;
            var planner = new RangeTransferPayload(services.Require<NodeCache<SlotValue>>().Inventory,
                services.Require<ICacheRawReader<StoredValue>>(), (IReplicaCacheMutations<StoredValue>)services.Require<OwnerCache>().Value);
            var range = new RangeTransferIdentity(view.ClusterId, Guid.NewGuid(), Guid.NewGuid(), route, route.Start, route.End, target,
                RangeDecisionLedger.Configuration(view, route.Owner), RangeDecisionLedger.Configuration(view, target), null, null);
            var keys = Enumerable.Range(0, 10).Select(i => KeyInRange(route, $"bytes-{i}")).OrderBy(key => RangePartitioner.Hash(key)).ToArray();
            using var channel = CreateBinaryChannel(owner.Address);
            var client = new CacheWireClient(channel);
            var value = new CacheValue { BinaryValue = new byte[payloadKiB * 1024] };
            foreach (var key in keys)
            {
                var write = new SetEntryAsyncRequest
                {
                    CacheName = cache, Key = key, OperationId = RpcOperationIdentity.New(), Entry = new CacheEntryWire { Value = value },
                };
                _ = await client.SetEntryAsync(write, cancellationToken: token);
            }

            var image = owner.Committer.Applier.RangePrefix!.Image;
            var single = await planner.PlanBatchAsync(range, image, 1, ReplicaTransferOptions.EntryBatchTargetBytes, token);
            _ = await Assert.That(single.Through).IsEqualTo(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(keys[0])));
            var first = await planner.PlanBatchAsync(range, image, HandoffFields.MaximumPlannedKeys, ReplicaTransferOptions.EntryBatchTargetBytes, token);
            // Seven full MiB leave no room for the wire framing and per-key retry records.
            const int budget = 7 * 1024 * 1024;
            _ = await Assert.That(ReplicaTransferOptions.EntryBatchTargetBytes).IsEqualTo(budget);
            _ = await Assert.That((first.Count, first.More)).IsEqualTo((expected, true)).Because($"first batch charged {first.Bytes} bytes");
            _ = await Assert.That(first.Through).IsEqualTo(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(keys[expected - 1])));
            _ = await Assert.That(first.Bytes <= budget && first.Bytes > expected * payloadKiB * 1024L).IsTrue();
            _ = await Assert.That(first.Bytes + payloadKiB * 1024L).IsGreaterThan((long)budget);
            var tail = await planner.PlanBatchAsync(range with { After = first.Through }, image,
                HandoffFields.MaximumPlannedKeys, ReplicaTransferOptions.EntryBatchTargetBytes, token);
            _ = await Assert.That((tail.Count, tail.More, tail.Through == null)).IsEqualTo((keys.Length - expected, false, true));
        }

        internal static async Task VerifyAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes.First();
            var target = Other(view.Groups!, parent.Owner);
            var source = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(source, view.Revision, token);
            var key = KeyInRange(parent, "shared");
            var second = KeyInRange(parent, "second");
            var absent = KeyInRange(parent, "blocked");
            var foreign = KeyInRange(view.Ranges.Routes.First(route => route.Owner != parent.Owner), "foreign");
            var compare = KeyInRange(parent, "compare");
            var expiry = await StoreIsolatedAsync((source.Address, source.App), key, token);
            var remove = new AtomicRemoveRequest { CacheName = CursorWire.Cache, OperationId = RpcOperationIdentity.New(), Keys = { key, second } };
            TryAddEntryAsyncRequest dropped;
            using (var writer = CreateBinaryChannel(source.Address))
            {
                var client = new CacheWireClient(writer);
                await CreateAndUpdateAsync(client, compare, token);
                dropped = await DropCreateReplyAsync(client, source.Address, KeyInRange(parent, "lost"), token);
            }

            await using var ingress = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(source.App), token);
            _ = await Assert.That(await ingress.SendAsync(token, "SET", key, "one")).IsEqualTo("+OK");
            _ = await Assert.That(await ingress.SendAsync(token, "SET", second, "two")).IsEqualTo("+OK");
            _ = await Assert.That(await ingress.SendAsync(token, "DEL", key, foreign)).StartsWith("-CROSSSLOT", StringComparison.Ordinal);
            _ = await Assert.That(await ingress.SendAsync(token, "GET", key)).IsEqualTo("one");
            _ = await Assert.That(await ingress.SendAsync(token, "DEL", key, second, key)).IsEqualTo(":2");
            _ = await Assert.That(await ingress.SendAsync(token, "DEL", second, key)).IsEqualTo(":0");
            await CursorWire.WriteNativeAsync(source, parent.Epoch, key, "one", token);
            await CursorWire.WriteNativeAsync(source, parent.Epoch, second, "two", token);
            await RemoveAsync(source, parent.Epoch);
            await CursorWire.WriteNativeAsync(source, parent.Epoch, key, "new-one", token);
            await CursorWire.WriteNativeAsync(source, parent.Epoch, second, "new-two", token);
            var scan = await ReadScanAtAsync(metadata.Address, view.ClusterId, token);
            _ = await Assert.That(scan.Revision).IsGreaterThan(0UL);
            var forward = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, forward, CursorHandoff.CursorCut.Sealed, token);
            await VerifyFrozenScanAsync(metadata.Address, view.ClusterId, scan.Revision, token);
            var pair = await CreateRace.FindAsync(nodes, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, catalog.Current!.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, parent.Epoch, [key, second, absent], null, token);
            var receiver = await ResumeRangeAsync(nodes, null, forward, catalog.Current!.Revision, key, token);
            var moved = catalog.Current!;
            await VerifyAsync(receiver, parent.Epoch + 1, moved.Revision);
            using (var writer = CreateBinaryChannel(receiver.Address))
                await VerifyCreateReplayAsync(new CacheWireClient(writer), dropped, token);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(moved, CursorWire.Cache, key, out var route)).IsTrue();
            var reverse = await CursorHandoff.ReserveRangeAsync(metadata, route.Parent, parent.Owner, Guid.NewGuid(), null, null, token);
            var returned = await ResumeRangeAsync(nodes, null, reverse, catalog.Current!.Revision, key, token);
            var revision = catalog.Current!.Revision;
            await VerifyAsync(returned, parent.Epoch + 2, revision);
            await control.RestartWithoutGenesisAsync(token);
            metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, revision, token);
            var restored = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(restored, revision, token);
            await VerifyAsync(restored, parent.Epoch + 2, metadata.App.Services.Require<CatalogHostState>().Current!.Revision);

            async Task RemoveAsync(Authority leader, ulong epoch)
            {
                using var channel = CreateBinaryChannel(leader.Address);
                var hint = CursorWire.DirectHint(leader, CursorWire.Cache, key, epoch);
                var answer = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.AtomicRemove, remove, AtomicRemoveResponse.Parser, token);
                _ = await Assert.That(answer.Removed).IsEqualTo(2U);
            }

            async Task VerifyAsync(Authority leader, ulong epoch, ulong expectedRevision)
            {
                await RemoveAsync(leader, epoch);
                await CursorWire.ReadAsync(leader, epoch, (key, "new-one", second, "new-two"), null, token);
                await VerifyValueAsync(leader.Address, compare, "updated-" + compare, token);
                _ = await Assert.That(await ReadIsolatedExpiryAsync((leader.Address, leader.App), key, token)).IsEqualTo(expiry);
                using var channel = CreateBinaryChannel(leader.Address);
                var page = await ReadScanAsync(channel, view.ClusterId, token, expectedRevision, leader.Committer.GroupId);
                _ = await Assert.That(page.Revision).IsEqualTo(expectedRevision);
                _ = await Assert.That(page.Keys.Contains(key) && page.Keys.Contains(second)).IsTrue();
                _ = await Assert.That(page.Keys.Contains(absent)).IsFalse();
            }
        }

        internal static async Task CreateAndUpdateAsync(CacheWireClient client, string key, CancellationToken token)
        {
            var create = new TryAddEntryAsyncRequest
            {
                CacheName = "default",
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "created-" + key } },
            };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
            var read = await client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = create.CacheName, Key = key }, cancellationToken: token);
            _ = await Assert.That(read.EntryVersion).IsNotNull();
            var compare = new UpdateAsyncRequest
            {
                CacheName = create.CacheName,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                ExpectedVersion = read.EntryVersion,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "updated-" + key } },
            };
            _ = await Assert.That((await client.UpdateAsync(compare, cancellationToken: token)).Updated).IsTrue();
            compare.OperationId = RpcOperationIdentity.New();
            compare.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "stale-" + key } };
            _ = await Assert.That((await client.UpdateAsync(compare, cancellationToken: token)).Updated).IsFalse();
        }

        internal static async Task<TryAddEntryAsyncRequest> DropCreateReplyAsync(CacheWireClient source, Uri address, string key, CancellationToken token)
        {
            var request = new TryAddEntryAsyncRequest
            {
                CacheName = "default",
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "created-on-source" } },
            };
            var read = new GetValueAsyncRequest { CacheName = request.CacheName, Key = request.Key };
            var upstream = new IPEndPoint(IPAddress.Loopback, address.Port);
            await using var proxy = TcpPartitionProxy.StartListening(upstream, token);
            using var caller = CreateBinaryChannel(new UriBuilder(address) { Port = proxy.ListenEndPoint.Port }.Uri);
            var transported = new CacheWireClient(caller);
            _ = await Assert.That((await transported.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
            proxy.Hold(ProxyDirection.UpstreamToClient);
            var ambiguous = transported.AddEntryIfAbsentAsync(request, cancellationToken: token);
            await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
            _ = await Assert.That(ambiguous.IsCompleted).IsFalse();
            _ = await Assert.That((await source.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
            await proxy.PartitionAsync();
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(ambiguous, TimeSpan.FromSeconds(8), TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.Unavailable);
            return request;
        }

        internal static async Task VerifyCreateReplayAsync(CacheWireClient target, TryAddEntryAsyncRequest request, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = request.CacheName, Key = request.Key };
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
            var remove = new RemoveAsyncRequest { CacheName = request.CacheName, Key = request.Key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await target.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
            _ = await Assert.That((await target.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Found).IsFalse().Because("replaying the retained operation must not resurrect the deleted key");
            request.OperationId = RpcOperationIdentity.New();
            _ = await Assert.That((await target.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
        }

        private static async Task VerifyFrozenScanAsync(Uri metadata, Guid cluster, ulong priorRevision, CancellationToken token)
        {
            var expired = ReadScanAtAsync(metadata, cluster, token, priorRevision);
            var stale = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(expired, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((stale.StatusCode, stale.Message)).IsEqualTo(
                (FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail));

            var current = ReadScanAtAsync(metadata, cluster, token);
            var frozen = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(current, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((frozen.StatusCode, frozen.Message)).IsEqualTo(
                (FrameStatus.Aborted, ClusterScanContract.TransferActiveDetail));
        }

        private static async Task<ClusterScanResponse> ReadScanAtAsync(
            Uri endpoint, Guid cluster, CancellationToken token, ulong revision = 0)
        {
            using var channel = CreateBinaryChannel(endpoint);
            return await ReadScanAsync(channel, cluster, token, revision);
        }

        private static Task<ClusterScanResponse> ReadScanAsync(
            PublicBinaryChannel channel, Guid cluster, CancellationToken token, ulong revision = 0, string group = "")
        {
            var request = new ClusterScanRequest
            {
                CacheName = "resp",
                ClusterId = cluster.ToString("N"),
                GroupId = group,
                Revision = revision,
                Limit = 16,
            };
            return channel.ExchangeAsync(BinaryOperation.ClusterScan, request, ClusterScanResponse.Parser, null, token);
        }

        private static async Task<DateTime> StoreIsolatedAsync((Uri Endpoint, ServerApplication Host) node, string key, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(node.Endpoint);
            var client = new CacheWireClient(channel);
            var expiry = TimeProvider.System.GetUtcNow().UtcDateTime.AddMinutes(10);
            var write = new SetEntryAsyncRequest
            {
                CacheName = IsolatedCache,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "isolated-value" }, ExpiresUtc = expiry },
            };
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            var stored = await ReadIsolatedExpiryAsync(node, key, token);
            _ = await Assert.That(Math.Abs(stored.Ticks - expiry.Ticks)).IsLessThan(TimeSpan.TicksPerMillisecond);
            return stored;
        }

        private static async Task<DateTime> ReadIsolatedExpiryAsync((Uri Endpoint, ServerApplication Host) node, string key, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(node.Endpoint);
            var request = new GetEntryAsyncRequest { CacheName = IsolatedCache, Key = key };
            var response = await new CacheWireClient(channel).GetEntryAsync(request, cancellationToken: token);
            _ = await Assert.That((response.Found, response.Entry?.Value?.StringValue)).IsEqualTo((true, "isolated-value"));
            _ = await Assert.That(response.Remaining > TimeSpan.Zero).IsTrue();
            var stored = await node.Host.Services.Require<OwnerCache>().Value.GetEntryAsync(new CacheKey(IsolatedCache, key), token);
            _ = await Assert.That(stored?.ExpiresUtc).IsNotNull();
            return ThrowHelper.Required(stored, "Missing stored entry.").ExpiresUtc.GetValueOrDefault();
        }

    }
}
