using System;
using System.Collections.Concurrent;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Interfaces;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises the first transfer to the admitted preferred voter over real mTLS replication.</summary>
[Category("CatalogHosting")]
public sealed class CatalogPreferredLeaderHostingTests : NodeIntegrationTestBase
{
    private static readonly TimeSpan StartupTransferTimeout = TimeSpan.FromSeconds(25);

    /// <summary>A late preferred voter takes the first tenure without changing ownership or losing a confirmed value.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(125_000)]
    public async Task AdmittedPreferredVoterTakesFirstTenure(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var volumes = new TempDirectory("catalog-preferred-late");
        var genesis = RangeHostingManifest.Create(Guid.NewGuid(), [CatalogTestHost.Voter(peers[0], 1), CatalogTestHost.Voter(peers[1], 2), CatalogTestHost.Voter(peers[2], 3)]);
        var applicant = CatalogTestHost.Voter(peers[3], 4);
        var path = Path.Join(volumes, "genesis.json");
        var disk = Path.Join(volumes, "preferred");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(genesis, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var trace = new ConcurrentQueue<string>();
            var rounds = new ElectionRoundCounter
            {
                Observe = (id, from, to, kind, round) => trace.Enqueue($"{kind} {id} {from}->{to} term={round}"),
                ObserveBallot = trace.Enqueue,
            };
            await using var a = await CatalogTestHost.StartVoterAsync(
                owned,
                (nodes[0], peers),
                path,
                Path.Join(volumes, "a"),
                token,
                configuration: (null, null, null, rounds.Register));
            await using var b = await CatalogTestHost.StartVoterAsync(
                owned,
                (nodes[1], peers),
                path,
                Path.Join(volumes, "b"),
                token,
                configuration: (null, null, null, rounds.Register));
            var (group, unmoved, term, key) = await PrepareFirstTenureAsync((a, b), (owned, nodes[3], peers), (genesis.ClusterId, disk, applicant), token);

            using var transfer = new StartupTransferLog(group.StorageId);

            void Configure(TestServiceCollection services)
            {
                rounds.Register(services);
                transfer.Bind(services);
            }

            await using var d = await CatalogTestHost.StartVoterAsync(owned, (nodes[3], peers), null, disk, token, (null, genesis.ClusterId), (null, null, null, Configure));
            await WaitForStartupTransferAsync(
                transfer,
                (group.StorageId, term, applicant.NodeId),
                [(a, nodes[0].Uri), (b, nodes[1].Uri), (d, nodes[3].Uri)],
                trace,
                token);
            await VerifyStartupTransferAsync((a, b, d), (nodes[0].Uri, group, unmoved, term, key), token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, genesis.Voters, applicant);
        }
    }

    private static async Task AdmitWithoutStartingAsync(
        (ClusterIdentity Identity, ClusterNode Node, ServerPeer[] Peers) network,
        (Guid Cluster, string Disk, CatalogNodeIdentity Node) joining,
        CancellationToken token)
    {
        var (identity, node, peers) = network;
        var (_, _, certificate) = await ClusterIdentity.ResolveForNodeAsync(identity, new TopologyOptions(peers) { NodeId = node.NodeId, Uri = node.Uri }, token);
        using var material = certificate!;
        using var volume = await RangeVolume.OpenAsync(joining.Disk, joining.Cluster, token);
        var store = new CatalogJoinStore(volume.DataDirectory, true);
        var request = await store.PrepareAsync(joining.Cluster, joining.Node with { Incarnation = Guid.Empty }, token, 3);
        var client = new CatalogSeedClient(material, TimeProvider.System);
        var reply = await client.JoinForAdmissionAsync([(peers[0].NodeId, peers[0].InterNodeUri!), (peers[1].NodeId, peers[1].InterNodeUri!)], request, token);
        _ = await Assert.That(reply.Status).IsEqualTo(CatalogJoinStatus.Accepted);
        _ = await store.CompleteAsync(reply, token);
    }

    private static async Task<(CatalogGroupPlan Group, RangeRoute Unmoved, ulong Term, string Key)> PrepareFirstTenureAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        (ClusterIdentity Identity, ClusterNode Node, ServerPeer[] Peers) network,
        (Guid Cluster, string Disk, CatalogNodeIdentity Node) joining,
        CancellationToken token)
    {
        var catalog = hosts.First.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(35), TimeProvider.System, token);
        var initial = catalog.Current!.Ranges!;
        var unmoved = initial.Routes[^1];
        await AdmitWithoutStartingAsync(network, joining, token);
        await CatalogTestHost.EnrollHostAsync(hosts, joining.Node.NodeId, token);
        var target = await CatalogTestHost.VerifyExpansionAsync(hosts, initial.Revision, token);
        var group = target.ToString("N");
        var a = hosts.First.Services.Require<IGroupLeaderTable>();
        var b = hosts.Second.Services.Require<IGroupLeaderTable>();
        await (First: a, Second: b, Group: group).WaitUntilAsync(
            static state => state.First.HasLocalAuthority(state.Group, out _) || state.Second.HasLocalAuthority(state.Group, out _),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            token);
        _ = await Assert.That(a.HasLocalAuthority(group, out var term) || b.HasLocalAuthority(group, out term)).IsTrue();
        var key = CatalogTestHost.KeyInRange(in unmoved, "preferred-value");
        await CatalogTestHost.WriteToLeaderAsync(hosts, (network.Peers[0].Uri, network.Peers[1].Uri), key, token);
        return (catalog.Current.Groups!.FindPlan(target)!, unmoved, term, key);
    }

    private static async Task VerifyStartupTransferAsync(
        (ServerApplication First, ServerApplication Second, ServerApplication Preferred) hosts,
        (Uri Endpoint, CatalogGroupPlan Group, RangeRoute Unmoved, ulong PriorTerm, string Key) confirmed,
        CancellationToken token)
    {
        var d = hosts.Preferred.Services.Require<IGroupLeaderTable>();
        var group = confirmed.Group.StorageId;
        await (Leaders: d, Group: group, confirmed.PriorTerm).WaitUntilAsync(
            static state => state.Leaders.HasLocalAuthority(state.Group, out var term) && term > state.PriorTerm,
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            token);
        _ = await Assert.That(d.HasLocalAuthority(group, out var elected)).IsTrue();
        _ = await Assert.That(elected).IsEqualTo(confirmed.PriorTerm + 1);
        _ = await Assert.That(hosts.First.Services.Require<IGroupLeaderTable>().HasLocalAuthority(group, out _)).IsFalse();
        _ = await Assert.That(hosts.Second.Services.Require<IGroupLeaderTable>().HasLocalAuthority(group, out _)).IsFalse();

        var registry = hosts.Preferred.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
        var status = await log!.GetStatusAsync(token);
        var votes = status.VotingConfiguration!;
        _ = await Assert.That((status.CurrentTerm, votes.Index, votes.Term, votes.IsJoint)).IsEqualTo((elected, 1UL, 1UL, false));
        _ = await Assert.That(votes.Members.AsSpan().SequenceEqual(confirmed.Group.Voters.AsSpan())).IsTrue();
        var catalog = hosts.Preferred.Services.Require<CatalogHostState>();
        _ = await Assert.That(NativeRangeAuthority.TryResolve(catalog.Current!, "default", confirmed.Key, out var owned)).IsTrue();
        _ = await Assert.That(owned.Parent).IsEqualTo(confirmed.Unmoved);
        _ = await Assert.That(owned.Placement.Plan.GroupId).IsEqualTo(confirmed.Unmoved.Owner);
        using var channel = CreateBinaryChannel(confirmed.Endpoint);
        var value = await new CacheWireClient(channel).GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = confirmed.Key }, cancellationToken: token);
        _ = await Assert.That(value.Found).IsTrue();
        _ = await Assert.That(value.Value?.StringValue).IsEqualTo("catalog-ready");
    }

    private static async Task WaitForStartupTransferAsync(
        StartupTransferLog transfer,
        (string Group, ulong Term, string Applicant) expected,
        (ServerApplication App, Uri Address)[] hosts,
        ConcurrentQueue<string> trace,
        CancellationToken token)
    {
        try
        {
            _ = await Assert.That(await transfer.Processed.WaitAsync(StartupTransferTimeout, TimeProvider.System, token)).IsEqualTo(expected.Term);
        }
        catch (TimeoutException error)
        {
            foreach (var line in trace)
            {
                if (line.Contains(expected.Group, StringComparison.Ordinal))
                    await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(line.AsMemory(), token);
            }

            var details = await CatalogElectionDiagnostics.DescribeAsync(hosts, expected.Group, null, token);
            throw new TimeoutException($"No processed transfer from term {expected.Term} to {expected.Applicant}. {details}", error);
        }
    }

    private sealed class StartupTransferLog : IServerLoggerFactory, IServerLogger
    {
        private readonly string _group;
        private readonly ITestOutput _output = TestContext.GetRequiredCurrent().Output;
        private readonly TaskCompletionSource<ulong> _processed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal StartupTransferLog(string group)
        {
            _group = group;
        }

        internal Task<ulong> Processed => _processed.Task;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public IServerLogger CreateLogger(string categoryName) => this;

        public void Dispose()
        {
        }

        public bool IsEnabled(ServerLogLevel logLevel) => logLevel == ServerLogLevel.Information;

        public void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (string.Equals(eventId.Name, "TransferProcessed", StringComparison.Ordinal) && state is LogEventState<(string Group, ulong Term)> info &&
                info[0].Value is string group && string.Equals(group, _group, StringComparison.Ordinal) && info[1].Value is ulong term)
            {
                _ = _processed.TrySetResult(term);
                _output.WriteLine(formatter(state, exception));
            }
        }

        internal void Bind(TestServiceCollection services) => _ = services.RemoveAll<IServerLoggerFactory>().AddSingleton<IServerLoggerFactory>(this);
    }
}
