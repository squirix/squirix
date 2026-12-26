using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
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
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static class DataJoint
    {
        private const string Value = "acknowledged-during-joint";

        internal static async Task RunAsync(CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("data-joint-restart");
            CatalogNodeIdentity[] voters = [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3), Voter(peers[3], 4)];
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [.. voters.AsSpan(0, 3)]);
            var path = Path.Join(directory, "genesis.json");
            var hosts = new (ServerApplication App, Uri Address)[nodes.Length];
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var network = (Identity: owned, Nodes: nodes, Peers: peers, Voters: voters);
                await OpenAsync(hosts, network, (directory, path, manifest.ClusterId), token);
                var durable = await CommitJointAsync(hosts, token);
                await CloseAsync(hosts);
                File.Delete(path);
                await OpenAsync(hosts, network, (directory, null, manifest.ClusterId), token);
                await VerifyFinalAsync(hosts, durable, token);
            }
            finally
            {
                await CloseAsync(hosts);
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, voters);
            }
        }

        private static async Task CloseAsync((ServerApplication App, Uri Address)[] hosts)
        {
            for (var index = 0; index < hosts.Length; index++)
            {
                if (hosts[index].App != null)
                    await hosts[index].App.DisposeAsync();
                hosts[index] = default;
            }
        }

        private static async Task OpenAsync(
            (ServerApplication App, Uri Address)[] hosts,
            (ClusterIdentity Identity, ClusterNode[] Nodes, ServerPeer[] Peers, CatalogNodeIdentity[] Voters) network,
            (string Directory, string? Manifest, Guid Cluster) storage,
            CancellationToken token)
        {
            for (var index = 0; index < hosts.Length; index++)
            {
                var node = network.Nodes[index];
                var voter = network.Voters[index];
                var initial = storage.Manifest != null;
                SquirixServerJoinOptions? settings = null;
                if (index == 3 && initial)
                {
                    var catalog = hosts[0].App.Services.Require<CatalogHostState>();
                    await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(35), TimeProvider.System, token);
                    settings = new SquirixServerJoinOptions
                    {
                        PeerAddress = voter.PeerAddress,
                        NativeAddress = voter.NativeAddress,
                        RespAddress = voter.RespAddress,
                        Seeds = [JoinSeed(network.Peers[0]), JoinSeed(network.Peers[1]), JoinSeed(network.Peers[2])],
                    };
                }

                var app = await StartVoterAsync(
                    network.Identity,
                    (node, network.Peers),
                    index == 3 ? null : storage.Manifest,
                    Path.Join(storage.Directory, voter.NodeId),
                    token,
                    index == 3 ? (settings, storage.Cluster) : null,
                    (voter.RespAddress, null, null, initial ? PauseWorkers : ManualWorker.Suppress<CatalogHandoffWorker>));
                hosts[index] = (app, node.Uri);
            }
        }

        private static void PauseWorkers(TestServiceCollection services)
        {
            ManualWorker.Suppress<CatalogHandoffWorker>(services);
            ManualWorker.Suppress<CatalogLearnerSyncService>(services);
        }

        private static Task WaitForJointAsync((ServerApplication App, Uri Address)[] hosts, string group, Guid groupId, CancellationToken token)
        {
            return (hosts, group, GroupId: groupId).WaitUntilValueAsync(
                static async (state, stopping) =>
                {
                    foreach (var (app, _) in state.hosts)
                    {
                        var current = app.Services.Require<CatalogHostState>().Current;
                        var committer = app.Services.Require<ReplicaGroupCommitters>().FindAuthorized(state.group);
                        if (committer?.Tenure is not { Authorized: true } leader ||
                            current?.Groups?.FindPlacement(state.GroupId)?.Learner is not { } assignment ||
                            !committer.Registry.TryGetLog(state.group, out var log))
                            continue;
                        if ((await log.GetStatusAsync(stopping)).VotingConfiguration is { IsJoint: true })
                            return true;

                        await app.Services.Require<ReplicaStateTransfers>().SyncLearnerAsync(committer, assignment, leader.Term, stopping);
                        return (await log.GetStatusAsync(stopping)).VotingConfiguration is { IsJoint: true };
                    }

                    return false;
                },
                TimeSpan.FromSeconds(40),
                token);
        }

        private static async Task<DurableJoint> CommitJointAsync((ServerApplication App, Uri Address)[] hosts, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            var owner = catalog.Current!.Ranges!.Routes[0];
            var probe = KeyInRange(in owner, "joint");
            var metadata = await RecycledRange.MetadataPairAsync(hosts, token);
            await EnrollHostAsync(metadata, "n4", token);
            await AssignLearnerAsync(metadata, owner.Owner, "n4", "n3", token);
            var group = owner.Owner.ToString("N");
            await WaitForJointAsync(hosts, group, owner.Owner, token);
            var leader = await FindLeaderAsync(hosts, group, null, token);
            var prior = leader.App.Services.Require<CatalogHostState>().Current!;
            var learner = prior.Groups!.FindPlacement(owner.Owner)!.Learner!;
            _ = await Assert.That(learner.Promotion).IsNull();
            _ = await Assert.That(learner.Proof).IsNotNull();
            var joint = await ConfirmJointAsync(hosts, group, token);
            _ = await Assert.That(joint.CanVoteInNewConfiguration(learner.Plan.CandidateNodeId)).IsTrue();
            _ = await Assert.That(joint.CanVote(learner.Plan.ReplacedNodeId)).IsTrue();
            _ = await Assert.That(joint.CanVoteInNewConfiguration(learner.Plan.ReplacedNodeId)).IsFalse();
            var oldHint = Hint(prior, leader, probe);
            _ = await Assert.That(oldHint.Range!.Configuration).IsLessThan(joint.Index);
            await DynamicMinorityNativeProbe.VerifyAsync(leader.Address, oldHint, CursorWire.Cache, [probe], token);

            // The catalog still advertises the pre-joint configuration. Use the Native leader endpoint
            // without a stale direct stamp and prove the write committed under the joint configuration.
            using var channel = CreateBinaryChannel(leader.Address);
            var request = CreateWrite(probe);
            request.CacheName = CursorWire.Cache;
            request.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = Encoding.UTF8.GetBytes(Value) } };
            _ = await new CacheWireClient(channel).SetEntryAsync(request, cancellationToken: token);
            _ = await Assert.That(leader.Committer.Registry.TryGetLog(group, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            _ = await Assert.That(ReplicaVotingRecord.Matches(joint, status.VotingConfiguration)).IsTrue();
            _ = await Assert.That(status.CommitIndex).IsGreaterThan(joint.Index);
            var entries = await log.GetCommittedEntriesAsync(joint.Index, int.CreateChecked(status.CommitIndex - joint.Index), token);
            var effects = 0;
            foreach (var entry in entries)
            {
                if (string.Equals(RangeMutationCodec.ReadData(in entry)?.OperationId, request.OperationId, StringComparison.Ordinal))
                {
                    _ = await Assert.That(entry.Term).IsEqualTo(leader.Term);
                    effects++;
                }
            }

            _ = await Assert.That(effects).IsEqualTo(1);
            return new DurableJoint(prior.ClusterId, owner, probe, learner, joint, leader.Term);
        }

        private static async Task<ReplicaVotingRecord> ConfirmJointAsync((ServerApplication App, Uri Address)[] hosts, string group, CancellationToken token)
        {
            ReplicaVotingRecord? expected = null;
            foreach (var (app, _) in hosts)
            {
                var registry = app.Services.Require<ReplicaGroupRegistry>();
                await (registry, group).WaitUntilValueAsync(
                    static async (state, stopping) =>
                    {
                        if (!state.registry.TryGetLog(state.group, out var log))
                            return false;
                        var status = await log.GetStatusAsync(stopping);
                        return status.VotingConfiguration is { IsJoint: true } joint && status.CommitIndex >= joint.Index;
                    },
                    TimeSpan.FromSeconds(25),
                    token);
                _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
                var current = (await log!.GetStatusAsync(token)).VotingConfiguration!;
                expected ??= current;
                _ = await Assert.That(ReplicaVotingRecord.Matches(expected, current)).IsTrue();
            }

            return expected!;
        }

        private static async Task VerifyFinalAsync((ServerApplication App, Uri Address)[] hosts, DurableJoint prior, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            var id = prior.Owner.Owner;
            await (catalog, id).WaitUntilAsync(
                static state => state.catalog.Current?.Groups?.FindPlacement(state.id)?.Learner?.Promotion != null,
                TimeSpan.FromSeconds(45),
                TimeProvider.System,
                token);
            var final = catalog.Current!;
            _ = await Assert.That(final.ClusterId).IsEqualTo(prior.Cluster);
            _ = await Assert.That(final.Ranges!.Routes[0]).IsEqualTo(prior.Owner);
            var placement = final.Groups!.FindPlacement(id)!;
            var learner = placement.Learner!;
            _ = await Assert.That((learner.Plan, learner.Revision, learner.Proof)).IsEqualTo((prior.Learner.Plan, prior.Learner.Revision, prior.Learner.Proof));
            var elected = await FindLeaderAsync(hosts, placement.StorageId, null, token, TimeSpan.FromSeconds(30));
            _ = await Assert.That(elected.Term).IsGreaterThan(prior.Term);
            await WaitForCatalogAsync(elected, final.Revision, token);
            _ = await Assert.That(elected.Committer.Registry.TryGetLog(placement.StorageId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            var voting = status.VotingConfiguration!;
            _ = await Assert.That(voting.Follows(prior.Joint, status.CommitIndex)).IsTrue();
            _ = await Assert.That(status.CommitIndex).IsGreaterThanOrEqualTo(voting.Index);
            _ = await Assert.That((voting.Index, voting.Term)).IsEqualTo((learner.Promotion!.ConfigurationIndex, learner.Promotion.ConfigurationTerm));
            var hint = Hint(final, elected, prior.Probe);
            _ = await Assert.That(hint.Range!.Configuration).IsEqualTo(voting.Index);
            using var channel = CreateBinaryChannel(elected.Address);
            var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = prior.Probe };
            var result = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(result.Found).IsTrue();
            _ = await Assert.That(Encoding.UTF8.GetString(result.Value!.BinaryValue.Span)).IsEqualTo(Value);
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(elected.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "GET", prior.Probe)).IsEqualTo(Value);
        }

        private static ClusterDirectHint Hint(CatalogCheckpoint state, Authority leader, string probe)
        {
            var invalid = !NativeRangeAuthority.TryResolve(state, CursorWire.Cache, probe, out var route) ||
                route.Parent != state.Ranges!.Routes[0] || !string.Equals(route.Placement.StorageId, leader.Committer.GroupId, StringComparison.Ordinal);
            return invalid
                ? throw new InvalidOperationException("The joint probe must resolve to the first data range.")
                : route.Hint(state.ClusterId, leader.Term);
        }

        private sealed record DurableJoint(Guid Cluster, RangeRoute Owner, string Probe, CatalogLearnerAssignment Learner, ReplicaVotingRecord Joint, ulong Term);
    }
}
