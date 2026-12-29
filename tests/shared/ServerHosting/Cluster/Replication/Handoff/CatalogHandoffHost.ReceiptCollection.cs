using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed partial class ParallelSlots
    {
        private static class Collection
        {
            internal static TimeProvider InitialClock() => new RollbackClock(-1);

            internal static async Task RunAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
                Authority metadata,
                (ParallelBatch Held, ParallelBatch Moving) batches,
                Keys[] keys,
                SlotRangeTrace model,
                (ParallelSlots Scenario, TryAddEntryAsyncRequest[] Requests) retry,
                CancellationToken token)
            {
                var moving = batches.Moving;
                var owner = moving.Intent.Parent;
                var groups = (Source: owner.Owner.ToString("N"), Target: moving.Intent.Target.ToString("N"));
                await retry.Scenario.DecideAsync(metadata, moving, model, keys, token);
                var pair = await CreateRace.FindAsync(cluster.Hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, token);
                foreach (var request in retry.Requests)
                    await VerifyBlockedAsync(pair, owner.Epoch, request, token);

                await retry.Scenario.PublishAsync(metadata, moving, model, keys, token);
                var key = keys[0].Slot == moving.Slot ? keys[0] : keys[1];
                await VerifyActiveAsync(pair, key, owner.Epoch, "before", token);
                var successor = await retry.Scenario.ReplaceAsync(cluster.Hosts, cluster.Control, pair.Target, token);
                await VerifyDeletedAsync(successor, retry.Requests, null, token);
                metadata = await FindLeaderAsync(cluster.Hosts, CatalogLogCommand.GroupId, null, token);
                await retry.Scenario.EvidenceAsync(metadata, "deleted-replayed", keys, model, token);
                await retry.Scenario.FinishAsync(metadata, batches.Held, model, keys, token);

                foreach (var (app, _) in cluster.Hosts)
                    await app.DisposeAsync();
                var clock = new RollbackClock(1);
                cluster.Control.Clock = clock;
                await cluster.Control.StartAllAsync(token);
                var recovered = await FindLeaderAsync(cluster.Hosts, groups.Target, null, token);
                using var channel = CreateBinaryChannel(recovered.Address);
                var latest = Math.Max(RangeRejectionFloor.IssuedAt(retry.Requests[0].OperationId), RangeRejectionFloor.IssuedAt(retry.Requests[1].OperationId));
                await CollectAsync(recovered, new CacheWireClient(channel), key, latest, token);
                clock.SetUtc(DateTimeOffset.FromUnixTimeMilliseconds(latest).AddSeconds(1));
                await VerifyDeletedAsync(recovered, retry.Requests, clock, token);
            }

            internal static async Task<TryAddEntryAsyncRequest[]> SeedAsync(Authority leader, Keys moving, CancellationToken token)
            {
                var source = leader.Address;
                using var channel = CreateBinaryChannel(source);
                var client = new CacheWireClient(channel);
                TryAddEntryAsyncRequest[] requests = [Create(moving.Generate("lost")), Create(moving.Generate("observed"))];

                // Older clients emitted unversioned random bytes. Even a plausible timestamp cannot make a v4 ID fresh.
                var legacy = Create(requests[0].Key);
                legacy.OperationId = requests[0].OperationId[..12] + "4" + requests[0].OperationId[13..];
                var pending = client.AddEntryIfAbsentAsync(legacy, cancellationToken: token);
                var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.CommitOutcomeUnknownDetail));
                _ = await Assert.That((await ReadAsync(client, legacy, token)).Found).IsFalse();
                await DropReplyAsync(source, client, requests[0], token);
                _ = await Assert.That((await client.AddEntryIfAbsentAsync(requests[1], cancellationToken: token)).Added).IsTrue();
                foreach (var request in requests)
                {
                    var read = await ReadAsync(client, request, token);
                    _ = await Assert.That(read.Value?.StringValue).IsEqualTo("first");
                    var remove = new RemoveAsyncRequest { CacheName = request.CacheName, Key = request.Key, OperationId = RpcOperationIdentity.New() };
                    _ = await Assert.That((await client.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
                    _ = await Assert.That((await ReadAsync(client, request, token)).Found).IsFalse();
                }

                _ = await Assert.That(await FloorAsync(leader, requests[0].Key, token)).IsEqualTo(GetClock(leader).Prior);
                return requests;
            }

            internal static async Task SeedPriorAsync(Authority leader, Keys moving, CancellationToken token)
            {
                var clock = GetClock(leader);
                var old = Create(moving.Generate("prior"));
                old.OperationId = Guid.CreateVersion7(clock.GetUtcNow()).ToString("N");
                using var channel = CreateBinaryChannel(leader.Address);
                var client = new CacheWireClient(channel);
                _ = await Assert.That((await client.AddEntryIfAbsentAsync(old, cancellationToken: token)).Added).IsTrue();
                clock.Prior = RangeRejectionFloor.IssuedAt(old.OperationId);
                clock.SetUtc(TimeProvider.System.GetUtcNow());
                await CollectAsync(leader, client, moving, clock.Prior, token);
            }

            private static Task CollectAsync(Authority node, CacheWireClient client, Keys moving, long minimum, CancellationToken token)
            {
                // Collection runs under the real group commit gate and requires a clock quorum.
                var trigger = moving.Generate("collect");
                long next = 0;
                return node.WaitUntilValueAsync(
                    async (authority, stopping) =>
                    {
                        if (authority.Committer.Applier.ServingRangePrefix is not { } prefix)
                            return false;
                        if (Floor(prefix, trigger) >= minimum)
                            return true;
                        var now = authority.Committer.Clock.GetUtcNow();
                        if (now.Ticks >= next)
                        {
                            next = now.AddSeconds(1).Ticks;
                            var request = Create(trigger);
                            request.OperationId = Guid.CreateVersion7(now).ToString("N");
                            _ = await client.AddEntryIfAbsentAsync(request, cancellationToken: stopping);
                        }

                        return false;
                    },
                    TimeSpan.FromSeconds(20),
                    token);
            }

            private static TryAddEntryAsyncRequest Create(string key) => new()
            {
                CacheName = "default",
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "first" } },
            };

            private static async Task DropReplyAsync(Uri source, CacheWireClient observer, TryAddEntryAsyncRequest request, CancellationToken token)
            {
                await using var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, source.Port), token);
                using var channel = CreateBinaryChannel(new UriBuilder(source) { Port = proxy.ListenEndPoint.Port }.Uri);
                var client = new CacheWireClient(channel);
                _ = await Assert.That((await ReadAsync(client, request, token)).Found).IsFalse();
                proxy.Hold(ProxyDirection.UpstreamToClient);
                var pending = client.AddEntryIfAbsentAsync(request, cancellationToken: token);
                await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
                _ = await Assert.That(pending.IsCompleted).IsFalse();
                _ = await Assert.That((await ReadAsync(observer, request, token)).Value?.StringValue).IsEqualTo("first");
                await proxy.PartitionAsync();
                var lost = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That(lost.StatusCode).IsEqualTo(FrameStatus.Unavailable);
            }

            private static async Task<long> FloorAsync(Authority node, string key, CancellationToken token)
            {
                var prefix = await node.Committer.Applier.WaitForStablePrefixAsync(token);
                return Floor(prefix, key);
            }

            private static long Floor(RangeServingPrefix prefix, string key)
            {
                var hash = RangePartitioner.Hash(key);
                foreach (var interval in prefix.Image.Floors)
                {
                    if (hash >= interval.Start && hash < interval.End)
                        return interval.Issued;
                }

                throw new InvalidOperationException("No rejection interval covers the replayed key.");
            }

            private static RollbackClock GetClock(Authority node) => node.Committer.Clock is RollbackClock clock
                ? clock
                : throw new InvalidOperationException("The collection test requires a rollback clock.");

            private static Task<GetValueAsyncResponse> ReadAsync(CacheWireClient client, TryAddEntryAsyncRequest request, CancellationToken token) => client.GetValueAsync(
                new GetValueAsyncRequest { CacheName = request.CacheName, Key = request.Key },
                cancellationToken: token);

            private static async Task VerifyBlockedAsync((Authority Source, Authority Target) pair, ulong epoch, TryAddEntryAsyncRequest request, CancellationToken token)
            {
                var target = pair.Target;
                using var channel = CreateBinaryChannel(target.Address);
                var direct = new ClusterDirectCall
                {
                    Operation = BinaryOperation.TryAddEntry,
                    Hint = CursorWire.DirectHint(target, request.CacheName, request.Key, epoch),
                    PayloadMessage = request,
                };
                var pending = channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, TryAddAsyncResponse.Parser, null, token);
                var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterNativeRedirect.Detail));
                _ = await Assert.That(refusal.Error.Trailers.Count).IsEqualTo(1);
                var trailer = refusal.Error.Trailers[0];
                _ = await Assert.That(trailer.Key).IsEqualTo(ClusterNativeRedirect.Trailer);
                var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
                var expected = CursorWire.DirectHint(pair.Source, request.CacheName, request.Key, epoch);
                _ = await Assert.That(redirect.Hint).IsEqualTo(expected);
            }

            private static async Task VerifyBoundaryAsync(CacheWireClient client, TryAddEntryAsyncRequest[] requests, long floor, RollbackClock clock, CancellationToken token)
            {
                // Removes and other creates in this interval can advance the floor past the original client's clock.
                var boundary = DateTimeOffset.FromUnixTimeMilliseconds(floor);
                var next = boundary.AddMilliseconds(1);
                clock.SetUtc(next);
                foreach (var request in requests)
                {
                    var atFloor = Create(request.Key);
                    atFloor.OperationId = Guid.CreateVersion7(boundary).ToString("N");
                    _ = await Assert.That(ReplicaOperationWindow.CanStart(atFloor.OperationId, clock.GetUtcNow())).IsTrue();
                    await VerifyUnknownAsync(client, atFloor, token);
                    _ = await Assert.That((await ReadAsync(client, atFloor, token)).Found).IsFalse();

                    var fresh = Create(request.Key);
                    fresh.OperationId = Guid.CreateVersion7(next).ToString("N");
                    _ = await Assert.That(ReplicaOperationWindow.CanStart(fresh.OperationId, clock.GetUtcNow(), floor)).IsTrue();
                    _ = await Assert.That((await client.AddEntryIfAbsentAsync(fresh, cancellationToken: token)).Added).IsTrue();
                    var read = await ReadAsync(client, fresh, token);
                    _ = await Assert.That((read.Found, read.Value?.StringValue)).IsEqualTo((true, "first"));
                }
            }

            private static async Task VerifyDeletedAsync(Authority target, TryAddEntryAsyncRequest[] requests, RollbackClock? clock, CancellationToken token)
            {
                using var channel = CreateBinaryChannel(target.Address);
                var client = new CacheWireClient(channel);
                _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
                if (clock == null)
                    _ = await Assert.That(await FloorAsync(target, requests[0].Key, token)).IsEqualTo(GetClock(target).Prior);

                foreach (var request in requests)
                {
                    _ = await Assert.That((await ReadAsync(client, request, token)).Found).IsFalse();
                    if (clock != null)
                    {
                        _ = await Assert.That(log!.Idempotency.Lookup(request.CacheName, request.OperationId, [], out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
                        var now = target.Committer.Clock.GetUtcNow();
                        _ = await Assert.That(ReplicaOperationWindow.CanStart(request.OperationId, now)).IsTrue();
                        var floor = await FloorAsync(target, request.Key, token);
                        _ = await Assert.That(ReplicaOperationWindow.CanStart(request.OperationId, now, floor)).IsFalse();
                        await VerifyUnknownAsync(client, request, token);
                    }
                    else
                    {
                        _ = await Assert.That((await client.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
                    }

                    _ = await Assert.That((await ReadAsync(client, request, token)).Found).IsFalse();
                }

                if (clock != null)
                {
                    var discarded = await FloorAsync(target, requests[0].Key, token);
                    await VerifyBoundaryAsync(client, requests, discarded, clock, token);
                }
            }

            private static async Task VerifyUnknownAsync(CacheWireClient client, TryAddEntryAsyncRequest request, CancellationToken token)
            {
                var pending = client.AddEntryIfAbsentAsync(request, cancellationToken: token);
                var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.CommitOutcomeUnknownDetail));
            }

            private sealed class RollbackClock : TimeProvider
            {
                private long _offset;

                internal RollbackClock(int direction)
                {
                    _offset = direction * (PolicyOptions.RfIdempotencyRetryWindow + PolicyOptions.RfIdempotencyClockSkewAllowance + TimeSpan.FromSeconds(5)).Ticks;
                }

                internal long Prior { get; set; }

                public override DateTimeOffset GetUtcNow() => System.GetUtcNow().AddTicks(Interlocked.Read(ref _offset));

                internal void SetUtc(DateTimeOffset instant) => _ = Interlocked.Exchange(ref _offset, (instant - System.GetUtcNow()).Ticks);
            }
        }
    }
}
