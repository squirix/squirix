using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Cluster.Replication.Handoff.CatalogHandoffHost;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.ChaosTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Delivers both catalog leaders' activations together and replays the former leader's command after a write.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    [Timeout(60_000)]
    public async Task WorkersShareActivationAcrossElection(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var directory = new TempDirectory("catalog-worker-election");
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        var path = Path.Join(directory, "genesis.json");
        var network = new ReplicaNetworkFaults();
        var race = new WorkerElection();
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var a = await StartVoterAsync(
                owned,
                (nodes[0], peers),
                path,
                Path.Join(directory, "a"),
                token,
                configuration: (null, null, null, network.Bind("n1", race.Attach)));
            await using var b = await StartVoterAsync(
                owned,
                (nodes[1], peers),
                path,
                Path.Join(directory, "b"),
                token,
                configuration: (null, null, null, network.Bind("n2", race.Attach)));
            await using var c = await StartVoterAsync(
                owned,
                (nodes[2], peers),
                path,
                Path.Join(directory, "c"),
                token,
                configuration: (null, null, null, network.Bind("n3", race.Attach)));
            await race.VerifyAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }
}
