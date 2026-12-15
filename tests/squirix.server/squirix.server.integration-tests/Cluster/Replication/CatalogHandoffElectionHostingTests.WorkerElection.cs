using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Delivers both catalog leaders' activations together and replays the former leader's command after a write.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(60_000)]
    public async Task WorkersShareActivationAcrossElection(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var directory = new TempDirectory("catalog-worker-election");
        var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        var path = Path.Join(directory, "genesis.json");
        var network = new ReplicaNetworkFaults();
        var race = new WorkerElection();
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token, configuration: (null, null, null, network.Bind("n1", race.Attach)));
            await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token, configuration: (null, null, null, network.Bind("n2", race.Attach)));
            await using var c = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token, configuration: (null, null, null, network.Bind("n3", race.Attach)));
            await race.VerifyAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }

    private sealed class WorkerElection
    {
        private const string Tag = "{worker-election}";
        private const string Key = "confirmed" + Tag;
        private readonly TaskCompletionSource<Delivery> _first = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource<Delivery> _next = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private bool _released;

        internal void Attach(TestServiceCollection services)
        {
            var index = services.FindIndex(static entry => entry.ServiceType == typeof(IHandoffPeerHandler));
            var registration = services[index];
            var factory = registration.ImplementationFactory!;
            services[index] = registration with
            {
                ImplementationFactory = provider => factory(provider) is IHandoffPeerHandler inner
                    ? new Buffer(this, inner)
                    : throw new InvalidOperationException("Missing handoff participant."),
            };
        }

        internal async Task VerifyAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            var former = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var catalog = former.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, token);
            var view = catalog.Current!;
            var slot = RedisHashSlot.GetSlot(Key);
            var owner = view.Slots!.Find(slot);
            var target = Other(view.Groups!, owner.GroupId);
            var source = await FindLeaderAsync(hosts, owner.GroupId.ToString("N"), null, token);
            using (var channel = CreateBinaryChannel(source.Address))
                await VerifyWriteAsync(new CacheWireClient(channel), Key, token);

            // Only reserve the slot. Both leaders must drive the actual handoff through their hosted workers.
            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, target, owner.Epoch);
            _ = await former.Committer.CommitCatalogAsync(Command(view.ClusterId, claim), token);
            var old = await _first.Task.WaitAsync(token);
            _ = await Assert.That(old.Peer).IsEqualTo(catalog.LocalNodeId);
            _ = await Assert.That(old.Request.Decision).IsGreaterThan(0UL);
            var (current, next) = await ElectAsync(hosts, network, former, old, token);
            var receiver = await FindLeaderAsync(hosts, target.ToString("N"), null, token);
            await CreateRace.WaitForViewsAsync((source, receiver), old.Request.Decision, token);
            _ = await Assert.That(HandoffInterval.Contains(old.Request.Intent, "default", "add{worker-election}"u8)).IsTrue().Because(old.Request.Intent.ToString());
            await CreateRace.VerifyAsync((source, receiver), ("add", owner.Epoch, owner.Epoch), (null, null), Tag, token);
            if (receiver.App.Services.Require<IHandoffPeerHandler>() is not Buffer handler)
                throw new InvalidOperationException("Missing activation buffer.");
            await DeliverTogetherAsync(receiver, handler.Inner, old, next, token);
            Volatile.Write(ref _released, true);
            await (current, slot).WaitUntilAsync(static state => CatalogTransferLedger.Find(state.current.Current!.Transfers, state.slot) == null, token);
            var final = current.Current!;
            var moved = final.Slots!.Find(slot);
            _ = await Assert.That((moved.GroupId, moved.Epoch)).IsEqualTo((target, owner.Epoch + 1));
            await (hosts, final.Revision).WaitUntilAsync(static state => HasAppliedCatalog(state.hosts, state.Revision), token);
            await CreateRace.VerifyAsync((source, receiver), ("add", owner.Epoch, moved.Epoch), (null, true), Tag, token);
            await VerifyReplayAsync(receiver, handler, old, token);
        }

        private static async Task VerifyReplayAsync(Authority receiver, Buffer handler, Delivery old, CancellationToken token)
        {
            await VerifyValueAsync(receiver.Address, Key, "catalog-ready", token);
            using var writer = CreateBinaryChannel(receiver.Address);
            var write = CreateWrite(Key);
            write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "newer" } };
            _ = await new CacheWireClient(writer).SetEntryAsync(write, cancellationToken: token);
            _ = await Assert.That(await handler.ExecuteAsync(old.Peer, old.Request, token)).IsNull();
            await VerifyValueAsync(receiver.Address, Key, "newer", token);
        }

        private static async Task DeliverTogetherAsync(Authority receiver, IHandoffPeerHandler handler, Delivery old, Delivery next, CancellationToken token)
        {
            Task<HandoffPeerReceipt?> first;
            Task<HandoffPeerReceipt?> second;
            using (await receiver.Committer.Gate.LockAsync(token))
            {
                first = handler.ExecuteAsync(old.Peer, old.Request, token);
                second = handler.ExecuteAsync(next.Peer, next.Request, token);
                _ = await Assert.That(first.IsCompleted || second.IsCompleted).IsFalse();
            }

            var replies = await Task.WhenAll(first, second);
            _ = await Assert.That(replies[0]?.Position).IsNotNull();
            _ = await Assert.That(replies[1]?.Position).IsEqualTo(replies[0]?.Position);
        }

        private async Task<(CatalogHostState Current, Delivery Next)> ElectAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, Authority former, Delivery old, CancellationToken token)
        {
            var live = Array.FindAll(hosts, host => host.App != former.App);
            _ = network.Connect(live[0].App.Services.Require<CatalogHostState>().LocalNodeId, live[1].App.Services.Require<CatalogHostState>().LocalNodeId);
            var successor = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token);
            _ = await Assert.That(successor.Term).IsGreaterThan(former.Term);
            var current = successor.App.Services.Require<CatalogHostState>();
            var next = await _next.Task.WaitAsync(token);
            _ = await Assert.That(next.Peer).IsEqualTo(current.LocalNodeId);
            _ = await Assert.That(next.Request.Intent).IsEqualTo(old.Request.Intent);
            _ = await Assert.That(next.Request.Decision).IsEqualTo(old.Request.Decision);
            network.Heal();
            return (current, next);
        }

        private sealed record Delivery(string Peer, HandoffPeerRequest Request);

        private sealed record Buffer(WorkerElection Race, IHandoffPeerHandler Inner) : IHandoffPeerHandler
        {
            public async Task<HandoffPeerReceipt?> ExecuteAsync(string peer, HandoffPeerRequest request, CancellationToken cancellationToken)
            {
                if (request.Step != HandoffPeerStep.Activate || Volatile.Read(ref Race._released))
                    return await Inner.ExecuteAsync(peer, request, cancellationToken);

                var delivery = new Delivery(peer, request);
                if (!Race._first.TrySetResult(delivery) && !string.Equals((await Race._first.Task).Peer, peer, StringComparison.Ordinal))
                    _ = Race._next.TrySetResult(delivery);

                return null;
            }
        }
    }
}
