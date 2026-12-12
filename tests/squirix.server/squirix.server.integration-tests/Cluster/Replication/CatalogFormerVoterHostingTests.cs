using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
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

/// <summary>Restarts a data voter that missed its own replacement while its local value was still present.</summary>
[NotInParallel]
public sealed class CatalogFormerVoterHostingTests : NodeIntegrationTestBase
{
    /// <summary>A stale disk cannot authorize direct operations or campaign against the new majority.</summary>
    /// <param name="replicas">Data voters per group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(40_000)]
    public async Task FormerVoterCannotServeOrCampaign(int replicas, CancellationToken token)
    {
        var nodes = new ClusterNode[replicas + 1];
        for (var index = 0; index < nodes.Length; index++)
            nodes[index] = new ClusterNode($"n{index + 1}", GetNextHttpUri());
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var root = new TempDirectory("catalog-former-voter");
        var voters = new CatalogNodeIdentity[replicas];
        for (var index = 0; index < replicas; index++)
            voters[index] = Voter(peers[index], index + 1);
        var genesis = new GenesisManifest(1, Guid.NewGuid(), [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)])
        {
            DataMembers = [.. voters.AsSpan(GenesisManifest.MetadataVoters)],
        };
        var applicant = Voter(peers[^1], nodes.Length);
        var path = Path.Join(root, "genesis.json");
        var hosts = new (ServerApplication App, Uri Address)[replicas - 1];
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            for (var index = 0; index < hosts.Length; index++)
                hosts[index] = (await StartAsync(index, null), nodes[index].Uri);
            await ExerciseAsync(hosts, (nodes[^2], applicant), peers, StartAsync, token);
        }
        finally
        {
            foreach (var (app, _) in hosts)
            {
                if (app != null)
                    await app.DisposeAsync();
            }

            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
            foreach (var voter in voters)
                ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
            ListenPortPool.IntegrationTests.ReleasePort(applicant.RespAddress.Port);
        }

        async Task<ServerApplication> StartAsync(int index, SquirixServerJoinOptions? settings)
        {
            var app = await VoterHost.StartDataVoterAsync(
                owned,
                (nodes[index], peers, replicas),
                settings == null ? path : null,
                Path.Join(root, nodes[index].NodeId),
                token,
                settings == null ? null : (settings, genesis.ClusterId),
                (null, null, null, ManualWorker.Suppress<CatalogHandoffWorker>, null));
            _ = await Assert.That(app.Services.Require<CatalogHostState>().LocalNodeId).IsEqualTo(nodes[index].NodeId);
            return app;
        }
    }

    private static async Task ExerciseAsync(
        (ServerApplication App, Uri Address)[] hosts,
        (ClusterNode Victim, CatalogNodeIdentity Applicant) change,
        ServerPeer[] peers,
        Func<int, SquirixServerJoinOptions?, Task<ServerApplication>> start,
        CancellationToken token)
    {
        var first = hosts[0].App;
        var catalog = first.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(15), TimeProvider.System, token);
        var range = catalog.Current!.Slots!.Ranges[0];
        var key = KeyInRange(in range, "former");
        var group = range.GroupId.ToString("N");
        var route = await CatalogHandoffElectionHostingTests.RecycledSlot.LeaderAsync(hosts, group, token);
        using (var channel = CreateBinaryChannel(route))
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);

        (ReplicaRpcHeader Header, ulong Index, ulong Term) delayed;
        await using (var victim = await start(hosts.Length, null))
            delayed = await CaptureAsync(victim, group, key, token);

        await CheckDeletionAsync(hosts, group, key, true, token);
        var stale = await CatalogHandoffElectionHostingTests.RecycledSlot.ReturnAsync(hosts, range, key, token);

        // Force the receivers to rebuild their fences from disk before the duplicate is delivered.
        foreach (var (app, _) in hosts)
            await app.DisposeAsync();
        for (var index = 0; index < hosts.Length; index++)
            hosts[index] = (await start(index, null), hosts[index].Address);
        first = hosts[0].App;
        catalog = first.Services.Require<CatalogHostState>();
        await CheckDeletionAsync(hosts, group, key, false, token);
        var settings = new SquirixServerJoinOptions
        {
            PeerAddress = change.Applicant.PeerAddress,
            NativeAddress = change.Applicant.NativeAddress,
            RespAddress = change.Applicant.RespAddress,
            Seeds = [JoinSeed(peers[0]), JoinSeed(peers[1])],
        };
        await using var replacement = await start(hosts.Length + 1, settings);
        await (catalog, range.GroupId).WaitUntilAsync(
            static state => state.catalog.Current?.Groups?.FindPlacement(state.GroupId)?.Learner?.Promotion != null,
            TimeSpan.FromSeconds(18),
            TimeProvider.System,
            token);
        var placement = catalog.Current!.Groups!.FindPlacement(range.GroupId)!;
        _ = await Assert.That(placement.IsAssigned(change.Victim.NodeId)).IsFalse();
        _ = await Assert.That(placement.IsAssigned(change.Applicant.NodeId)).IsTrue();
        await using var former = await start(hosts.Length, null);
        await VerifyFencedAsync((former, first), delayed, (change.Victim.Uri, range.Epoch, key), token);
        (ServerApplication App, Uri Address)[] current = [.. hosts, (replacement, change.Applicant.NativeAddress)];
        await CheckDeletionAsync(current, group, key, false, token);
        await CatalogHandoffElectionHostingTests.RecycledSlot.ReplayAsync(current, former, stale, key, token);
    }

    private static async Task CheckDeletionAsync(
        (ServerApplication App, Uri Address)[] hosts, string group, string key, bool remove, CancellationToken token)
    {
        var route = await CatalogHandoffElectionHostingTests.RecycledSlot.LeaderAsync(hosts, group, token);
        using var channel = CreateBinaryChannel(route);
        var client = new CacheWireClient(channel);
        if (remove)
        {
            var request = new RemoveAsyncRequest { CacheName = "default", Key = key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await client.RemoveAsync(request, cancellationToken: token)).Removed).IsTrue();
        }

        var read = new GetValueAsyncRequest { CacheName = "default", Key = key };
        _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
    }

    private static async Task<(ReplicaRpcHeader Header, ulong Index, ulong Term)> CaptureAsync(ServerApplication third, string group, string key, CancellationToken token)
    {
        var node = third.Services.Require<CatalogHostState>().LocalNodeId;
        var local = third.Services.Require<OwnerLocalCache>().Value;
        await (local, key).WaitUntilValueAsync(
            static async (state, stopping) => string.Equals(
                StoredValueProbe.Text((await state.local.GetEntryAsync("default", state.key, stopping))?.Value), "catalog-ready", StringComparison.Ordinal),
            TimeSpan.FromSeconds(10),
            token);
        _ = await Assert.That(third.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var log)).IsTrue();
        var status = await log!.GetStatusAsync(token);
        _ = await Assert.That(status.VotingConfiguration!.CanVote(node)).IsTrue();
        var header = new ReplicaRpcHeader(group, status.TopologyFingerprint, status.ConfigurationGeneration, status.CurrentTerm + 1, node, node)
        {
            EffectiveVoting = status.VotingConfiguration,
        };
        return (header, status.LastLogIndex, status.LastLogTerm);
    }

    private static async Task VerifyFencedAsync(
        (ServerApplication Former, ServerApplication Current) hosts,
        (ReplicaRpcHeader Header, ulong Index, ulong Term) delayed,
        (Uri Endpoint, ulong Epoch, string Key) data,
        CancellationToken token)
    {
        var group = delayed.Header.GroupId;
        _ = await Assert.That(hosts.Current.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var log)).IsTrue();
        var before = await log!.GetStatusAsync(token);
        _ = await Assert.That(before.VotingConfiguration!.CanVote(delayed.Header.SenderNodeId)).IsFalse();
        var votes = hosts.Former.Services.Require<IReplicaVoteGateway>();
        var vote = await votes.RequestVoteAsync("n1", delayed.Header, delayed.Index, delayed.Term, token);
        _ = await Assert.That((vote.Granted, vote.RefusalCode)).IsEqualTo((false, RefusalCodes.NotMember));
        _ = await Assert.That((await log.GetStatusAsync(token)).CurrentTerm).IsEqualTo(before.CurrentTerm);
        _ = await Assert.That(hosts.Former.Services.Require<ReplicaGroupCommitters>().FindAuthorized(group)).IsNull();
        await DynamicMinorityNativeProbe.VerifyAsync(data.Endpoint, (group, data.Epoch, delayed.Header.Term - 1), "default", [data.Key], token);
    }
}
