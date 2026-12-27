using System;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static class Traffic
    {
        private const string IsolatedCache = "isolated";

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
            var expectedVersion = await Assert.That(read.EntryVersion).IsNotNull();
            var compare = new UpdateAsyncRequest
            {
                CacheName = create.CacheName,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                ExpectedVersion = expectedVersion,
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

        internal static async Task PlanAsync((ServerApplication App, Uri Address)[] nodes, int payloadKiB, int expected, CancellationToken token)
        {
            const string cache = "byte-plan";
            var catalog = nodes[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var route = view.Ranges!.Routes[0];
            var target = Other(view.Groups!, route.Owner);
            var owner = await FindLeaderAsync(nodes, route.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(owner, view.Revision, token);
            var services = owner.App.Services;
            var planner = CreatePlanner(services);
            var range = new RangeTransferIdentity(
                view.ClusterId,
                Guid.NewGuid(),
                Guid.NewGuid(),
                route,
                route.Start,
                route.End,
                target,
                RangeDecisionLedger.Configuration(view, route.Owner),
                RangeDecisionLedger.Configuration(view, target),
                null,
                null);
            var keys = OrderedKeys(in route);
            using var channel = CreateBinaryChannel(owner.Address);
            var client = new CacheWireClient(channel);
            var value = new CacheValue { BinaryValue = new byte[payloadKiB * 1024] };
            foreach (var key in keys)
            {
                var write = new SetEntryAsyncRequest
                {
                    CacheName = cache,
                    Key = key,
                    OperationId = RpcOperationIdentity.New(),
                    Entry = new CacheEntryWire { Value = value },
                };
                _ = await client.SetEntryAsync(write, cancellationToken: token);
            }

            var storedPrefix = await owner.Committer.Applier.WaitForStablePrefixAsync(token);
            var image = storedPrefix.Image;
            var single = await planner.PlanBatchAsync(range, image, 1, ReplicaTransferOptions.EntryBatchTargetBytes, token);
            _ = await Assert.That(single.Through).IsEqualTo(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(keys[0])));
            var first = await planner.PlanBatchAsync(range, image, HandoffFields.MaximumPlannedKeys, ReplicaTransferOptions.EntryBatchTargetBytes, token);

            // Seven full MiB leave no room for the wire framing and per-key retry records.
            const int budget = 7 * 1024 * 1024;
            _ = await Assert.That((first.Count, first.More, ReplicaTransferOptions.EntryBatchTargetBytes)).IsEqualTo((expected, true, budget))
                            .Because($"first batch charged {first.Bytes} bytes");
            _ = await Assert.That(first.Through).IsEqualTo(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(keys[expected - 1])));
            _ = await Assert.That(first.Bytes <= budget && first.Bytes > expected * payloadKiB * 1024L).IsTrue();
            _ = await Assert.That(first.Bytes + (payloadKiB * 1024L)).IsGreaterThan(long.CreateChecked(budget));
            var tail = await planner.PlanBatchAsync(
                range with { After = first.Through },
                image,
                HandoffFields.MaximumPlannedKeys,
                ReplicaTransferOptions.EntryBatchTargetBytes,
                token);
            _ = await Assert.That((tail.Count, tail.More, tail.Through == null)).IsEqualTo((keys.Length - expected, false, true));
        }

        internal static async Task VerifyAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token, ReplicaNetworkFaults? lag = null)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[0];
            var target = Other(view.Groups!, parent.Owner);
            var source = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(source, view.Revision, token);
            var key = KeyInRange(in parent, "shared");
            var second = KeyInRange(in parent, "second");
            var absent = KeyInRange(in parent, "blocked");
            var foreign = KeyInRange(view.Ranges.Routes.First(route => route.Owner != parent.Owner), "foreign");
            var compare = KeyInRange(in parent, "compare");
            var expiry = await StoreIsolatedAsync((source.Address, source.App), key, token);
            var remove = new AtomicRemoveRequest { CacheName = CursorWire.Cache, OperationId = RpcOperationIdentity.New(), Keys = { key, second } };
            var dropped = await PrepareLostCreateAsync(source, compare, parent, token);

            await using var ingress = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(source.App), token);
            await VerifyIngressAsync(ingress, source, parent.Epoch, (key, second, foreign), remove, token);
            await CursorWire.WriteNativeAsync(source, parent.Epoch, key, "new-one", token);
            await CursorWire.WriteNativeAsync(source, parent.Epoch, second, "new-two", token);
            var receiver = await MoveTrafficAsync(nodes, metadata, catalog, (parent, target, view.ClusterId), (key, second, absent), token);
            var moved = catalog.Current!;
            var expected = (key, second, absent, compare, expiry, view.ClusterId);
            await VerifyMovedAsync(receiver, parent.Epoch + 1, moved.Revision, expected, remove, token);
            using (var writer = CreateBinaryChannel(receiver.Address))
                await VerifyCreateReplayAsync(new CacheWireClient(writer), dropped, token);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(moved, CursorWire.Cache, key, out var route)).IsTrue();
            var reverse = await CursorHandoff.ReserveRangeAsync(metadata, route.Parent, parent.Owner, Guid.NewGuid(), null, null, token);
            var returned = await TransferRunner.ResumeRangeAsync(nodes, null, reverse, catalog.Current!.Revision, key, token);
            var revision = catalog.Current.Revision;
            await VerifyMovedAsync(returned, parent.Epoch + 2, revision, expected, remove, token);
            await VerifyRestartAsync(nodes, control, (parent, revision), expected, remove, lag, token);
        }

        internal static async Task VerifyCreateReplayAsync(CacheWireClient target, TryAddEntryAsyncRequest request, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = request.CacheName, Key = request.Key };
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
            var remove = new RemoveAsyncRequest { CacheName = request.CacheName, Key = request.Key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await target.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
            _ = await Assert.That((await target.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Found).IsFalse()
                            .Because("replaying the retained operation must not resurrect the deleted key");
            request.OperationId = RpcOperationIdentity.New();
            _ = await Assert.That((await target.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
        }

        internal static async Task VerifyRestartAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CursorHosts control,
            (RangeRoute Parent, ulong Revision) before,
            (string Key, string Second, string Absent, string Compare, DateTime Expiry, Guid Cluster) expected,
            AtomicRemoveRequest remove,
            ReplicaNetworkFaults? lag,
            CancellationToken token)
        {
            var (parent, revision) = before;
            var group = parent.Owner.ToString("N");
            if (lag != null)
            {
                // A quorum can finish the return move before n3 applies it. Isolate only
                // after the common restart point, so n3 misses the new catalog term.
                await (nodes, revision).WaitUntilAsync(static state => HasAppliedCatalog(state.nodes, state.revision), token);
                _ = lag.Connect("n1", "n2");
                lag.AdmitOnlyCandidate(group, "n3");
            }

            await control.RestartWithoutGenesisAsync(token);
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await (catalog, revision).WaitUntilAsync(static state => state.catalog.Serving?.Revision >= state.revision, token);
            var scan = await ReadScanAtAsync(metadata.Address, expected.Cluster, token);
            _ = await Assert.That(scan.Revision).IsGreaterThanOrEqualTo(revision);
            var restored = await FindLeaderAsync(nodes, group, null, token);
            if (lag != null)
            {
                try
                {
                    await WaitForCatalogAsync(restored, revision, token);
                    var local = restored.App.Services.Require<CatalogHostState>();
                    _ = await Assert.That(local.LocalNodeId).IsEqualTo("n3");
                    _ = await Assert.That(local.Current!.Revision).IsLessThan(scan.Revision);
                    var pending = ReadScanAtAsync(restored.Address, expected.Cluster, token, scan.Revision, group);
                    var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(10), TimeProvider.System, token);
                    _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.Unavailable, ClusterScanContract.CatalogRevisionBehindDetail));
                }
                finally
                {
                    lag.RestoreCandidates();
                    lag.Heal();
                }
            }

            await WaitForCatalogAsync(restored, scan.Revision, token);
            await VerifyMovedAsync(restored, parent.Epoch + 2, scan.Revision, expected, remove, token);
        }

        private static RangeTransferPayload CreatePlanner(IServiceProvider services)
        {
            var inventory = services.Require<NodeCache<SlotValue>>().RangeKeys();
            var reader = services.Require<ICacheRawReader<StoredValue>>();
            return services.Require<OwnerCache>().Value is IReplicaCacheMutations<StoredValue> mutations
                ? new RangeTransferPayload(inventory, reader, mutations)
                : throw new InvalidOperationException("The range planner requires replica mutations from the owner cache.");
        }

        private static async Task<Authority> MoveTrafficAsync(
            (ServerApplication App, Uri Address)[] nodes,
            Authority metadata,
            CatalogHostState catalog,
            (RangeRoute Parent, Guid Target, Guid Cluster) route,
            (string Key, string Second, string Absent) keys,
            CancellationToken token)
        {
            var (parent, target, cluster) = route;
            var (key, second, absent) = keys;
            var scan = await ReadScanAtAsync(metadata.Address, cluster, token);
            _ = await Assert.That(scan.Revision).IsGreaterThan(0UL);
            var forward = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, forward, CursorHandoff.CursorCut.Sealed, token);
            await VerifyFrozenScanAsync(metadata.Address, cluster, scan.Revision, token);
            var pair = await CreateRace.FindAsync(nodes, (parent.Owner.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, catalog.Current!.Revision, token);
            await CursorWire.VerifyFencedAsync(pair, parent.Epoch, [key, second, absent], null, token);
            return await TransferRunner.ResumeRangeAsync(nodes, null, forward, catalog.Current.Revision, key, token);
        }

        private static string[] OrderedKeys(in RangeRoute route)
        {
            var keys = new string[10];
            var order = new (ulong Hash, int Index)[keys.Length];
            for (var i = 0; i < keys.Length; i++)
            {
                keys[i] = KeyInRange(in route, $"bytes-{i}");
                order[i] = (RangePartitioner.Hash(keys[i]), i);
            }

            Array.Sort(order, keys);
            return keys;
        }

        private static async Task<TryAddEntryAsyncRequest> PrepareLostCreateAsync(Authority source, string compare, RangeRoute parent, CancellationToken token)
        {
            using var writer = CreateBinaryChannel(source.Address);
            var client = new CacheWireClient(writer);
            await CreateAndUpdateAsync(client, compare, token);
            return await DropCreateReplyAsync(client, source.Address, KeyInRange(in parent, "lost"), token);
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

        private static Task<ClusterScanResponse> ReadScanAsync(PublicBinaryChannel channel, Guid cluster, CancellationToken token, ulong revision = 0, string group = "")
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

        private static async Task<ClusterScanResponse> ReadScanAtAsync(Uri endpoint, Guid cluster, CancellationToken token, ulong revision = 0, string group = "")
        {
            using var channel = CreateBinaryChannel(endpoint);
            return await ReadScanAsync(channel, cluster, token, revision, group);
        }

        private static async Task RemoveAsync(Authority leader, ulong epoch, string key, AtomicRemoveRequest remove, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var hint = CursorWire.DirectHint(leader, CursorWire.Cache, key, epoch);
            var answer = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.AtomicRemove, remove, AtomicRemoveResponse.Parser, token);
            _ = await Assert.That(answer.Removed).IsEqualTo(2U);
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

        private static async Task VerifyFrozenScanAsync(Uri metadata, Guid cluster, ulong priorRevision, CancellationToken token)
        {
            var expired = ReadScanAtAsync(metadata, cluster, token, priorRevision);
            var stale = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(expired, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((stale.StatusCode, stale.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail));

            var current = ReadScanAtAsync(metadata, cluster, token);
            var frozen = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(current, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((frozen.StatusCode, frozen.Message)).IsEqualTo((FrameStatus.Aborted, ClusterScanContract.TransferActiveDetail));
        }

        private static async Task VerifyIngressAsync(
            RespSocketProbe ingress,
            Authority source,
            ulong epoch,
            (string Key, string Second, string Foreign) keys,
            AtomicRemoveRequest remove,
            CancellationToken token)
        {
            var (key, second, foreign) = keys;
            _ = await Assert.That(await ingress.SendAsync(token, "SET", key, "one")).IsEqualTo("+OK");
            _ = await Assert.That(await ingress.SendAsync(token, "SET", second, "two")).IsEqualTo("+OK");
            _ = await Assert.That(await ingress.SendAsync(token, "DEL", key, foreign)).StartsWith("-CROSSSLOT", StringComparison.Ordinal);
            _ = await Assert.That(await ingress.SendAsync(token, "GET", key)).IsEqualTo("one");
            _ = await Assert.That(await ingress.SendAsync(token, "DEL", key, second, key)).IsEqualTo(":2");
            _ = await Assert.That(await ingress.SendAsync(token, "DEL", second, key)).IsEqualTo(":0");
            await CursorWire.WriteNativeAsync(source, epoch, key, "one", token);
            await CursorWire.WriteNativeAsync(source, epoch, second, "two", token);
            await RemoveAsync(source, epoch, key, remove, token);
        }

        private static async Task VerifyMovedAsync(
            Authority leader,
            ulong epoch,
            ulong expectedRevision,
            (string Key, string Second, string Absent, string Compare, DateTime Expiry, Guid Cluster) expected,
            AtomicRemoveRequest remove,
            CancellationToken token)
        {
            var (key, second, absent, compare, expiry, cluster) = expected;
            await RemoveAsync(leader, epoch, key, remove, token);
            await CursorWire.ReadAsync(leader, epoch, (key, "new-one", second, "new-two"), null, token);
            await VerifyValueAsync(leader.Address, compare, "updated-" + compare, token);
            _ = await Assert.That(await ReadIsolatedExpiryAsync((leader.Address, leader.App), key, token)).IsEqualTo(expiry);
            using var channel = CreateBinaryChannel(leader.Address);
            var catalog = leader.App.Services.Require<CatalogHostState>();
            var localRevision = catalog.Current?.Revision;
            ClusterScanResponse page;
            try
            {
                page = await ReadScanAsync(channel, cluster, token, expectedRevision, leader.Committer.GroupId);
            }
            catch (ServerCallException)
            {
                var details = await CatalogElectionDiagnostics.DescribeAsync([(leader.App, leader.Address)], leader.Committer.GroupId, null, token);
                TestContext.GetRequiredCurrent().Output.WriteLine($"Scan failed: expected revision={expectedRevision}, local before scan={localRevision}, selected term={leader.Term}. {details}");
                throw;
            }

            _ = await Assert.That(page.Revision).IsEqualTo(expectedRevision);
            _ = await Assert.That(page.Keys.Contains(key) && page.Keys.Contains(second)).IsTrue();
            _ = await Assert.That(page.Keys.Contains(absent)).IsFalse();
        }
    }
}
