using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Replaces an uncommitted source index in a new term, then moves the slot without acknowledging the displaced operation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(170_000)]
    public Task QueuedWriteCannotAcknowledgeReusedIndex(CancellationToken token) => QueuedWrite.VerifyAsync(token);

    private static class QueuedWrite
    {
        private const string Tag = "{queued-source-write}";
        private const string Original = "original" + Tag;
        private const string Displaced = "displaced" + Tag;
        private const string Cache = "default";

        internal static async Task VerifyAsync(CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-queued-source");
            var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token, configuration: (null, null, null, network.Bind("n1")));
                await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token, configuration: (null, null, null, network.Bind("n2")));
                await using var c = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token, configuration: (null, null, null, network.Bind("n3")));
                await ExerciseQueueAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, token);
            }
            finally
            {
                foreach (var node in nodes)
                    ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
                foreach (var voter in manifest.Voters)
                    ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
            }
        }

        private static async Task ExerciseQueueAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, token);
            var view = catalog.Current!;
            var slot = RedisHashSlot.GetSlot(Original);
            var owner = view.Slots!.Find(slot);
            var target = Other(view.Groups!, owner.GroupId);
            var sourceGroup = owner.GroupId.ToString("N");
            var source = await FindLeaderAsync(hosts, sourceGroup, null, token);
            using (var baseline = CreateBinaryChannel(source.Address))
                await VerifyWriteAsync(new CacheWireClient(baseline), Original, token);

            var operation = RpcOperationIdentity.New();
            var nodeId = source.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var held = network.HoldAppend(nodeId, sourceGroup, operation);
            var request = SendCreateAsync(source, owner.Epoch, operation, "forbidden-old-write", token);
            try
            {
                var abandoned = await held.WaitForEntryAsync(token);
                _ = await Assert.That(request.IsCompleted).IsFalse();
                _ = await Assert.That(abandoned.Term).IsEqualTo(source.Term);
                await VerifyUncommittedAsync(source, abandoned.LogIndex, token);
                held.Isolate();
                var elected = await FindLeaderAsync(hosts, sourceGroup, source.App, token);
                await VerifyReplacementAsync(elected, abandoned, operation, token);

                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var frozen = await StartAsync(metadata, (slot, owner, target), null, token);
                var groups = (sourceGroup, target.ToString("N"));
                var pending = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pending, frozen.Revision, token);
                await CreateRace.VerifyAsync(pending, ("after-reused-index-freeze", owner.Epoch, owner.Epoch), (null, null), Tag, token);
                held.Heal();
                held.Release();
                await VerifyRejectedAsync(request, token);
                await VerifyActivationAsync((metadata, hosts), (slot, groups, owner.Epoch, source), token);
            }
            finally
            {
                held.Dispose();
                Task pending = request;
                await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private static async Task VerifyUncommittedAsync(Authority source, ulong index, CancellationToken token)
        {
            _ = await Assert.That(source.Committer.Registry.TryGetLog(source.Committer.GroupId, out var local)).IsTrue();
            await (Log: local!, index, source.Term).WaitUntilValueAsync(
                static async (state, stopping) => await state.Log.GetTermAtAsync(state.index, stopping) == state.Term,
                token);
            _ = await Assert.That((await local!.GetStatusAsync(token)).CommitIndex).IsLessThan(index);
        }

        private static async Task VerifyReplacementAsync(Authority elected, FollowerLogEntry abandoned, string operation, CancellationToken token)
        {
            _ = await Assert.That(elected.Term).IsGreaterThan(abandoned.Term);
            _ = await Assert.That(elected.Committer.Registry.TryGetLog(elected.Committer.GroupId, out var leader)).IsTrue();
            var committed = await leader!.GetCommittedEntriesAsync(abandoned.LogIndex - 1, 1, token);
            _ = await Assert.That(committed.Count).IsEqualTo(1);
            var recovered = committed[0];
            _ = await Assert.That((recovered.LogIndex, recovered.Term)).IsEqualTo((abandoned.LogIndex, elected.Term));
            var canonical = ReplicaLogCodec.DecodeBorrowed(recovered.Payload);
            _ = await Assert.That(canonical?.OperationId).IsNotEqualTo(operation);
            _ = await Assert.That(canonical?.MutationKind).IsEqualTo(ReplicaMutationKinds.LeaderNoop);
            await Console.Out.WriteLineAsync($"Source {elected.Committer.GroupId} replaced index {abandoned.LogIndex} from term {abandoned.Term} with term {recovered.Term}.");
        }

        private static async Task VerifyActivationAsync(
            (Authority Metadata, (ServerApplication App, Uri Address)[] Hosts) state,
            (int Slot, (string Source, string Target) Groups, ulong Epoch, Authority Former) placement,
            CancellationToken token)
        {
            var active = await AdvanceAsync(state.Metadata, CatalogTransferAction.ObserveActivation, token);
            var owner = active.Slots!.Find(placement.Slot);
            _ = await Assert.That((owner.GroupId.ToString("N"), owner.Epoch)).IsEqualTo((placement.Groups.Target, placement.Epoch + 1));
            var pair = await CreateRace.FindAsync(state.Hosts, placement.Groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, active.Revision, token);
            await VerifyValueAsync(pair.Target.Address, Original, "catalog-ready", token);
            using var channel = CreateBinaryChannel(pair.Target.Address);
            var cache = new CacheWireClient(channel);
            var read = await cache.GetValueAsync(new GetValueAsyncRequest { CacheName = Cache, Key = Displaced }, cancellationToken: token);
            _ = await Assert.That(read.Found).IsFalse();
            await DynamicMinorityNativeProbe.VerifyAsync(
                placement.Former.Address, (placement.Groups.Source, placement.Epoch, placement.Former.Term), Cache, [Displaced], token);
            var created = await SendCreateAsync(pair.Target, owner.Epoch, RpcOperationIdentity.New(), "new-owner-write", token);
            _ = await Assert.That(created.Added).IsTrue();
            await VerifyValueAsync(pair.Target.Address, Displaced, "new-owner-write", token);
        }

        private static async Task<TryAddAsyncResponse> SendCreateAsync(
            Authority leader, ulong epoch, string operation, string value, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var add = new TryAddEntryAsyncRequest
            {
                CacheName = Cache,
                Key = Displaced,
                OperationId = operation,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
            };
            var direct = new ClusterDirectCall
            {
                Operation = BinaryOperation.TryAddEntry,
                Hint = new ClusterDirectHint(leader.Committer.GroupId, epoch, leader.Term),
                PayloadMessage = add,
            };
            return await channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, TryAddAsyncResponse.Parser, null, token);
        }

        private static async Task VerifyRejectedAsync(Task abandoned, CancellationToken token)
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(abandoned, TimeSpan.FromSeconds(20), TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode is FrameStatus.Aborted or FrameStatus.FailedPrecondition or FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
                .IsTrue().Because(failure.Message);
        }
    }
}
