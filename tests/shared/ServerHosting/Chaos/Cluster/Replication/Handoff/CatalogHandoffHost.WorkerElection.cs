using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed class WorkerElection
    {
        private readonly TaskCompletionSource<Delivery> _first = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<Delivery> _next = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _released;

        internal void Attach(TestServiceCollection services)
        {
            var index = services.FindIndex(static entry => entry.ServiceType == typeof(IRangeHandoffHandler));
            var registration = services[index];
            var factory = registration.ImplementationFactory!;
            services[index] = registration with
            {
                ImplementationFactory = provider => factory(provider) is IRangeHandoffHandler inner
                    ? new Buffer(this, inner)
                    : throw new InvalidOperationException("Missing handoff participant."),
            };
        }

        internal async Task VerifyAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            var former = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var catalog = former.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[1];
            var key = KeyInRange(in parent, "confirmed");
            var add = KeyInRange(in parent, "add");
            var target = Other(view.Groups!, parent.Owner);
            var source = await FindLeaderAsync(hosts, parent.Owner.ToString("N"), null, token);
            using (var channel = CreateBinaryChannel(source.Address))
                await VerifyWriteAsync(new CacheWireClient(channel), key, token);

            // Only reserve the range. Both leaders must drive the actual handoff through their hosted workers.
            var id = await CursorHandoff.ReserveRangeAsync(former, parent, target, Guid.NewGuid(), null, null, token);
            var old = await _first.Task.WaitAsync(token);
            _ = await Assert.That(old.Peer).IsEqualTo(catalog.LocalNodeId);
            _ = await Assert.That(old.Request.Identity).IsEqualTo(id);
            var decision = old.Request.Record!.Decision!.Value.Index;
            _ = await Assert.That(decision).IsGreaterThan(0UL);
            var (current, next) = await ElectAsync(hosts, network, former, old, token);
            var receiver = await FindLeaderAsync(hosts, target.ToString("N"), null, token);
            await CreateRace.WaitForViewsAsync((source, receiver), decision, token);
            var stale = new ClusterDirectHint(source.Committer.GroupId, parent.Epoch, source.Term)
            {
                Range = new NativeRangeStamp(id.Cluster, parent.Id, id.SourceConfiguration, Guid.Empty, RangePartitioner.Hash(add)),
            };
            var pending = new ClusterDirectHint(receiver.Committer.GroupId, parent.Epoch, receiver.Term, true)
            {
                Range = new NativeRangeStamp(id.Cluster, parent.Id, id.TargetConfiguration, id.Attempt, RangePartitioner.Hash(add)),
            };
            await RaceAsync(source, receiver, add, stale, pending, null, token);
            if (receiver.App.Services.Require<IRangeHandoffHandler>() is not Buffer handler)
                throw new InvalidOperationException("Missing activation buffer.");
            await DeliverTogetherAsync(receiver, handler.Inner, old, next, token);
            Volatile.Write(ref _released, true);
            await (current, id).WaitUntilAsync(static s => RangeHandoffProof.Find(s.current.Current, s.id) is { Released: > 0 }, token);
            var final = current.Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(final, "default", add, out var moved)).IsTrue();
            _ = await Assert.That((moved.Parent.Owner, moved.Parent.Epoch)).IsEqualTo((target, parent.Epoch + 1));
            await (hosts, final.Revision).WaitUntilAsync(static state => HasAppliedCatalog(state.hosts, state.Revision), token);
            await RaceAsync(source, receiver, add, stale, moved.Hint(id.Cluster, receiver.Term), true, token);
            await VerifyValueAsync(receiver.Address, add, "target", token);
            await VerifyReplayAsync(receiver, handler, old, key, token);
        }

        private static async Task DeliverTogetherAsync(Authority receiver, IRangeHandoffHandler handler, Delivery old, Delivery next, CancellationToken token)
        {
            Task<RangePeerFrame?> first;
            Task<RangePeerFrame?> second;
            using (await receiver.Committer.Gate.LockAsync(token))
            {
                first = handler.ExecuteRangeAsync(old.Peer, old.Request, token);
                second = handler.ExecuteRangeAsync(next.Peer, next.Request, token);
                _ = await Assert.That(first.IsCompleted || second.IsCompleted).IsFalse();
            }

            var replies = await Task.WhenAll(first, second);
            _ = await Assert.That(replies[0]?.Record?.Position).IsNotNull();
            _ = await Assert.That(replies[1]?.Record?.Position).IsEqualTo(replies[0]?.Record?.Position);

            var original = next.Request.Record!;
            var changed = original with { Digest = (original.Digest[0] == '0' ? "1" : "0") + original.Digest[1..] };
            try
            {
                _ = await receiver.Committer.CommitRangeTransferAsync(changed, token, receiver.Term);
                throw new InvalidOperationException("A different activation reused the applied receipt.");
            }
            catch (ServerCallException error) when (string.Equals(error.Message, ServerOpContract.SlotTransferInProgressDetail, StringComparison.Ordinal))
            {
                var receiptPrefix = await receiver.Committer.Applier.WaitForStablePrefixAsync(token, replies[0]!.Record!.Position.Index);
                _ = await Assert.That(receiptPrefix.ForkReplay().Latest(original.Identity.Attempt)?.Position).IsEqualTo(replies[0]?.Record?.Position);
            }
        }

        private static async Task RaceAsync(
            Authority source,
            Authority receiver,
            string add,
            ClusterDirectHint stale,
            ClusterDirectHint destination,
            bool? expected,
            CancellationToken token)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var left = TryAddAsync(source, stale, "source");
            var right = TryAddAsync(receiver, destination, "target");
            gate.SetResult();
            var outcomes = await Task.WhenAll(left, right);
            _ = await Assert.That(outcomes[0]).IsNull();
            _ = await Assert.That(outcomes[1]).IsEqualTo(expected);
            return;

            async Task<bool?> TryAddAsync(Authority node, ClusterDirectHint hint, string value)
            {
                using var channel = CreateBinaryChannel(node.Address);
                var request = new TryAddEntryAsyncRequest
                {
                    CacheName = "default",
                    Key = add,
                    OperationId = RpcOperationIdentity.New(),
                    Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
                };
                await gate.Task.WaitAsync(token);
                try
                {
                    return (await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.TryAddEntry, request, TryAddAsyncResponse.Parser, token)).Added;
                }
                catch (ServerCallException error) when (!string.Equals(error.Message, ServerOpContract.CommitOutcomeUnknownDetail, StringComparison.Ordinal) &&
                                                        error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
                {
                    return null;
                }
            }
        }

        private static async Task VerifyReplayAsync(Authority receiver, Buffer handler, Delivery old, string key, CancellationToken token)
        {
            await VerifyValueAsync(receiver.Address, key, "catalog-ready", token);
            using var writer = CreateBinaryChannel(receiver.Address);
            var write = CreateWrite(key);
            write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "newer" } };
            _ = await new CacheWireClient(writer).SetEntryAsync(write, cancellationToken: token);
            _ = await Assert.That(await handler.ExecuteRangeAsync(old.Peer, old.Request, token)).IsNull();
            await VerifyValueAsync(receiver.Address, key, "newer", token);
        }

        private async Task<(CatalogHostState Current, Delivery Next)> ElectAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority former,
            Delivery old,
            CancellationToken token)
        {
            var live = Array.FindAll(hosts, host => host.App != former.App);
            _ = network.Connect(live[0].App.Services.Require<CatalogHostState>().LocalNodeId, live[1].App.Services.Require<CatalogHostState>().LocalNodeId);
            var successor = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token);
            _ = await Assert.That(successor.Term).IsGreaterThan(former.Term);
            var current = successor.App.Services.Require<CatalogHostState>();
            var next = await _next.Task.WaitAsync(token);
            _ = await Assert.That(next.Peer).IsEqualTo(current.LocalNodeId);
            _ = await Assert.That(next.Request.Identity).IsEqualTo(old.Request.Identity);
            _ = await Assert.That(next.Request.Record!.Decision).IsEqualTo(old.Request.Record!.Decision);
            network.Heal();
            return (current, next);
        }

        private sealed record Buffer(WorkerElection Race, IRangeHandoffHandler Inner) : IRangeHandoffHandler
        {
            public async Task<RangePeerFrame?> ExecuteRangeAsync(string peer, RangePeerFrame request, CancellationToken token)
            {
                // Keep the worker from publishing until both direct deliveries have returned.
                if (request.Action == RangePeerAction.Read && Race._next.Task.IsCompletedSuccessfully && request.Group == request.Identity.Target &&
                    request.Identity == (await Race._next.Task).Request.Identity && !Volatile.Read(ref Race._released))
                    return null;

                if (request.Action != RangePeerAction.Append || request.Record?.Step != RangeTransferStep.Activate || Volatile.Read(ref Race._released))
                    return await Inner.ExecuteRangeAsync(peer, request, token);

                var delivery = new Delivery(peer, request);
                if (!Race._first.TrySetResult(delivery) && !string.Equals((await Race._first.Task).Peer, peer, StringComparison.Ordinal))
                    _ = Race._next.TrySetResult(delivery);

                return null;
            }
        }

        private sealed record Delivery(string Peer, RangePeerFrame Request);
    }
}
