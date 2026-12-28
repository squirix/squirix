using System;
using System.Diagnostics;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.IntegrationTests.Cluster.Replication;
using Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;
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
using TUnit.Core.Enums;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>Restarts a data voter that missed its own replacement while its local value was still present.</summary>
[ExecutionPriority(Priority.High)]
public sealed class CatalogFormerVoterHostingTests : NodeIntegrationTestBase
{
    /// <summary>A stale disk cannot authorize direct operations or campaign against the new majority.</summary>
    /// <param name="replicas">Data voters per group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(40_000)]
    [ExecutionPriority(Priority.Critical)]
    public async Task FormerVoterCannotServeOrCampaign(int replicas, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();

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
        var genesis = RangeHostingManifest.Create(
            Guid.NewGuid(),
            [.. voters.AsSpan(0, GenesisManifest.MetadataVoters)],
            dataMembers: [.. voters.AsSpan(GenesisManifest.MetadataVoters)]);
        var applicant = Voter(peers[^1], nodes.Length);
        var path = Path.Join(root, "genesis.json");
        var hosts = new (ServerApplication App, Uri Address)[replicas - 1];
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            for (var index = 0; index < hosts.Length; index++)
                hosts[index].Address = nodes[index].Uri;
            Stage("start");
            await StartAllAsync(hosts, StartAsync);
            await ExerciseAsync(hosts, (nodes[^2], applicant), peers, StartAsync, Stage, token);
            Stage("verified");
        }
        finally
        {
            Stage("cleanup");
            await StopAllAsync(hosts);
            Stage("stopped");
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, voters, applicant);
        }

        return;

        void Stage(string name)
        {
            TestContext.GetRequiredCurrent().Output.WriteLine(
                $"former-voter RF{replicas} stage={name} elapsedMs={Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0} queued={ThreadPool.PendingWorkItemCount} threads={ThreadPool.ThreadCount}");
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
            return await VerifyStartedVoterAsync(app, nodes[index].NodeId);
        }
    }

    private static async Task<(ReplicaRpcHeader Header, ulong Index, ulong Term)> CaptureAsync(ServerApplication third, string group, string key, CancellationToken token)
    {
        var node = third.Services.Require<CatalogHostState>().LocalNodeId;
        var local = third.Services.Require<OwnerCache>().Value;
        await (local, key).WaitUntilValueAsync(
            static async (state, stopping) => string.Equals(
                StoredValueProbe.Text((await state.local.GetEntryAsync(new CacheKey("default", state.key), stopping))?.Value),
                "catalog-ready",
                StringComparison.Ordinal),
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

    private static async Task CheckDeletionAsync((ServerApplication App, Uri Address)[] hosts, string group, string key, bool remove, CancellationToken token)
    {
        var route = await CatalogHandoffHost.RecycledRange.LeaderAsync(hosts, group, token);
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

    private static async Task ExerciseAsync(
        (ServerApplication App, Uri Address)[] hosts,
        (ClusterNode Victim, CatalogNodeIdentity Applicant) change,
        ServerPeer[] peers,
        Func<int, SquirixServerJoinOptions?, Task<ServerApplication>> start,
        Action<string> stage,
        CancellationToken token)
    {
        var first = hosts[0].App;
        var catalog = first.Services.Require<CatalogHostState>();
        stage("bootstrap");
        await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(15), TimeProvider.System, token);
        stage("write");
        var range = catalog.Current!.Ranges!.Routes[0];
        var key = KeyInRange(in range, "former");
        _ = await Assert.That(NativeRangeAuthority.TryResolve(catalog.Current, "default", key, out var owner)).IsTrue();
        var group = range.Owner.ToString("N");
        var route = await CatalogHandoffHost.RecycledRange.LeaderAsync(hosts, group, token);
        using (var channel = CreateBinaryChannel(route))
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);

        (ReplicaRpcHeader Header, ulong Index, ulong Term) delayed;
        stage("capture-voter");
        await using (var victim = await start(hosts.Length, null))
            delayed = await CaptureAsync(victim, group, key, token);

        stage("delete");
        await CheckDeletionAsync(hosts, group, key, true, token);
        stage("return-range");
        var stale = await CatalogHandoffHost.RecycledRange.ReturnAsync(hosts, range, key, token);

        // Force the receivers to rebuild their fences from disk before the duplicate is delivered.
        await RestartAsync(hosts, start, stage);
        first = hosts[0].App;
        catalog = first.Services.Require<CatalogHostState>();
        stage("verify-recovery");
        await CheckDeletionAsync(hosts, group, key, false, token);
        var settings = new SquirixServerJoinOptions
        {
            PeerAddress = change.Applicant.PeerAddress,
            NativeAddress = change.Applicant.NativeAddress,
            RespAddress = change.Applicant.RespAddress,
            Seeds = [JoinSeed(peers[0]), JoinSeed(peers[1])],
        };
        stage("join");
        await using var replacement = await start(hosts.Length + 1, settings);
        await PromoteAsync(hosts, change, range.Owner, stage, token);
        stage("restart-former");
        await using var former = await start(hosts.Length, null);
        var staleHint = owner.Hint(catalog.Manifest.ClusterId, delayed.Header.Term - 1);
        stage("check-fences");
        await VerifyFencedAsync((former, first), delayed, (change.Victim.Uri, staleHint, key), token);
        (ServerApplication App, Uri Address)[] current = [.. hosts, (replacement, change.Applicant.NativeAddress)];
        stage("verify-deletion");
        await CheckDeletionAsync(current, group, key, false, token);
        stage("replay");
        await CatalogHandoffHost.RecycledRange.ReplayAsync(current, former, stale, key, stage, token);
    }

    private static async Task PromoteAsync(
        (ServerApplication App, Uri Address)[] hosts,
        (ClusterNode Victim, CatalogNodeIdentity Applicant) change,
        Guid group,
        Action<string> stage,
        CancellationToken token)
    {
        var catalog = hosts[0].App.Services.Require<CatalogHostState>();
        stage("enroll");
        var seeds = await CatalogHandoffHost.RecycledRange.MetadataPairAsync(hosts, token);
        await EnrollHostAsync(seeds, change.Applicant.NodeId, token);
        stage("assign-learner");
        seeds = await CatalogHandoffHost.RecycledRange.MetadataPairAsync(hosts, token);
        await AssignLearnerAsync(seeds, group, change.Applicant.NodeId, change.Victim.NodeId, token);
        stage("promotion");
        await (catalog, GroupId: group).WaitUntilAsync(
            static state => state.catalog.Current?.Groups?.FindPlacement(state.GroupId)?.Learner?.Promotion != null,
            TimeSpan.FromSeconds(18),
            TimeProvider.System,
            token);
        var placement = catalog.Current!.Groups!.FindPlacement(group)!;
        _ = await Assert.That(placement.IsAssigned(change.Victim.NodeId)).IsFalse();
        _ = await Assert.That(placement.IsAssigned(change.Applicant.NodeId)).IsTrue();
    }

    private static async Task RestartAsync((ServerApplication App, Uri Address)[] hosts, Func<int, SquirixServerJoinOptions?, Task<ServerApplication>> start, Action<string> stage)
    {
        stage("cold-stop");
        await StopAllAsync(hosts);
        stage("cold-start");
        await StartAllAsync(hosts, start);
    }

    private static async Task StartAllAsync((ServerApplication App, Uri Address)[] hosts, Func<int, SquirixServerJoinOptions?, Task<ServerApplication>> start)
    {
        var starts = new Task<ServerApplication>[hosts.Length];
        for (var index = 0; index < hosts.Length; index++)
            starts[index] = start(index, null);
        var started = await VoterHost.StartVotersAsync(starts);
        for (var index = 0; index < hosts.Length; index++)
            hosts[index].App = started[index];
    }

    private static async Task StopAllAsync((ServerApplication App, Uri Address)[] hosts)
    {
        var stops = new Task[hosts.Length];
        for (var index = 0; index < hosts.Length; index++)
            stops[index] = StopAsync(index);
        await Task.WhenAll(stops);
        return;

        async Task StopAsync(int index)
        {
            if (hosts[index].App is { } app)
            {
                await app.DisposeAsync();
                var address = hosts[index].Address;
                hosts[index] = default;
                hosts[index].Address = address;
            }
        }
    }

    private static async Task VerifyFencedAsync(
        (ServerApplication Former, ServerApplication Current) hosts,
        (ReplicaRpcHeader Header, ulong Index, ulong Term) delayed,
        (Uri Endpoint, ClusterDirectHint Hint, string Key) data,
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
        await DynamicMinorityNativeProbe.VerifyAsync(data.Endpoint, data.Hint, "default", data.Key, token);
    }

    private static async Task<ServerApplication> VerifyStartedVoterAsync(ServerApplication app, string nodeId)
    {
        try
        {
            _ = await Assert.That(app.Services.Require<CatalogHostState>().LocalNodeId).IsEqualTo(nodeId);
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }
}
