using System;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Quorum-confirmed hit and miss lookups cannot outlive the source's serving generation.</summary>
    /// <param name="replicas">Data voters per group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(40_000)]
    public Task LookupCannotCrossSourceRevocation(int replicas, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.RevokedRead, token);

    private sealed partial class ParallelSlots
    {
        private static class RevokedRead
        {
            internal static async Task RunAsync(ParallelSlots scenario, (ServerApplication App, Uri Address)[] hosts, CursorHosts control, CancellationToken token)
            {
                var state = hosts[0].App.Services.Require<CatalogHostState>();
                await state.WaitUntilAsync(static value => value.Current?.Slots != null, TimeSpan.FromSeconds(20), TimeProvider.System, token);
                var initial = state.Current!;
                var keys = Select(initial);
                var key = keys[0];
                var owner = initial.Slots!.Find(key.Slot);
                var target = Other(initial.Groups!, owner.GroupId);
                var groups = (Source: owner.GroupId.ToString("N"), Target: target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
                var model = Keys.Bind(scenario, initial, keys);
                var before = Values(key, "before");
                await CursorWire.WriteAsync(pair.Source, owner.Epoch, before, key.History, token);
                var live = await ConfirmAsync(pair.Source, key, owner.Epoch, token);
                var held = await ConfirmAsync(pair.Source, key, owner.Epoch, token);
                var address = pair.Source.Address;
                await using var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, address.Port), token);
                using var channel = CreateBinaryChannel(new UriBuilder(address) { Port = proxy.ListenEndPoint.Port }.Uri);
                var delayed = await HoldResponseAsync(new CacheWireClient(channel), proxy, key, token);
                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await scenario.EvidenceAsync(metadata, "quorum-confirmed", keys, model, token);

                var range = new CatalogTransferRange(key.Slot, key.Slot + 1);
                var pending = await BeginAsync(metadata, (key.Slot, range), owner, target, model, keys, token);
                await scenario.FinishAsync(metadata, pending, model, keys, token);
                await VerifyActiveAsync(pair, key, owner.Epoch, "before", token);
                var after = (key.Native, "overwritten", key.Missing, "created");
                await CursorWire.WriteAsync(pair.Target, owner.Epoch + 1, after, key.History, token);
                await VerifyRevokedAsync(live, token);
                proxy.Release(ProxyDirection.UpstreamToClient);
                var response = await delayed.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
                _ = await Assert.That(Encoding.UTF8.GetString(response.Value!.BinaryValue.Span)).IsEqualTo(before.NativeValue);
                await scenario.EvidenceAsync(metadata, "target-ack", keys, model, token);
                _ = await scenario.ReplaceAsync(hosts, control, pair.Source, token);
                pair = await CreateRace.FindAsync(hosts, groups, null, token);
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await CreateRace.WaitForViewsAsync(pair, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, token);

                await VerifyRevokedAsync(held, token);
                await CursorWire.VerifyRefusedAsync(pair.Source, owner.Epoch, [key.Native, key.Missing], false, key.History, token);
                await CursorWire.ReadAsync(pair.Target, owner.Epoch + 1, after, key.History, token);
                await scenario.EvidenceAsync(metadata, "verified", keys, model, token);
            }

            private static async Task<Task<GetValueAsyncResponse>> HoldResponseAsync(
                CacheWireClient client, TcpPartitionProxy proxy, Keys key, CancellationToken token)
            {
                var miss = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key.Missing };
                _ = await Assert.That((await client.GetValueAsync(miss, cancellationToken: token)).Found).IsFalse();
                proxy.Hold(ProxyDirection.UpstreamToClient);
                var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key.Native };
                var delayed = client.GetValueAsync(get, cancellationToken: token);
                await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
                _ = await Assert.That(delayed.IsCompleted).IsFalse();
                return delayed;
            }

            private static async Task<Pending> ConfirmAsync(Authority source, Keys key, ulong epoch, CancellationToken token)
            {
                var services = source.App.Services;
                var cache = new ReplicatedCache(services.Require<OwnerLocalCache>().Value, services.Require<ReplicaGroupCommitters>(), true);

                // Stop at the production boundary between quorum confirmation and the first access to storage.
                var hitCall = key.History!.Begin(source, epoch, "Native", "GET", key.Native);
                var hit = await cache.FenceReadAsync(CursorWire.Cache, key.Native, token);
                var missCall = key.History.Begin(source, epoch, "Native", "GET", key.Missing);
                var miss = await cache.FenceReadAsync(CursorWire.Cache, key.Missing, token);
                return new Pending(hit, hitCall, miss, missCall);
            }

            private static async Task VerifyRevokedAsync(Pending pending, CancellationToken token)
            {
                var limit = TimeSpan.FromSeconds(3);
                var rejected = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending.Hit.GetEntryAsync(token).AsTask(), limit, TimeProvider.System, token);
                var absent = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending.Miss.GetValueWithDeadlineAsync(token).AsTask(), limit, TimeProvider.System, token);
                _ = await Assert.That((rejected.StatusCode, rejected.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
                _ = await Assert.That((absent.StatusCode, absent.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
                pending.HitCall.Complete("refused");
                pending.MissCall.Complete("refused");
            }

            private sealed record Pending(ReplicaReadLookup Hit, ClientHistory.Call HitCall, ReplicaReadLookup Miss, ClientHistory.Call MissCall);
        }
    }
}
