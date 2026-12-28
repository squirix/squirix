using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static partial class CursorHandoff
    {
        internal static async Task RunExpandedAsync(CursorSchedule schedule, CancellationToken token)
        {
            // A fourth genesis member would raise the replication factor. Join it after RF3 bootstrap instead.
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri()), new("n4", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("cursor-rf3-join");
            CatalogNodeIdentity[] voters = [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)];
            var applicant = Voter(peers[3], 4);
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [.. voters]);
            var path = Path.Join(directory, "genesis.json");
            var hosts = new (ServerApplication App, Uri Address)[voters.Length];
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var network = new ReplicaNetworkFaults();
                var control = new CursorHosts((owned, nodes[..3], peers), (path, directory), (hosts, voters, network, true));
                await control.StartAllAsync(token);
                var catalog = hosts[0].App.Services.Require<CatalogHostState>();
                await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(35), TimeProvider.System, token);
                var settings = new JoinOptions
                {
                    PeerAddress = applicant.PeerAddress,
                    NativeAddress = applicant.NativeAddress,
                    RespAddress = applicant.RespAddress,
                    Seeds = [JoinSeed(peers[0]), JoinSeed(peers[1]), JoinSeed(peers[2])],
                };
                await using var joined = await StartVoterAsync(
                    owned,
                    (nodes[3], peers),
                    null,
                    Path.Join(directory, applicant.NodeId),
                    token,
                    (settings, manifest.ClusterId),
                    (null, null, null, ManualWorker.Suppress<CatalogHandoffWorker>));
                await ExpandAsync(hosts, joined, catalog, applicant.NodeId, token);

                // Both participants must remain on the original three voters after admission.
                var target = catalog.Current!.Ranges!.Routes[2].Owner;
                await RunAsync(hosts, (network, control), schedule, token, target);
            }
            finally
            {
                foreach (var (app, _) in hosts)
                {
                    if (app != null)
                        await app.DisposeAsync();
                }

                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, applicant);
            }
        }

        private static async Task ExpandAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ServerApplication joined,
            CatalogHostState catalog,
            string applicant,
            CancellationToken token)
        {
            // Always include the non-data voter in the catalog checks, regardless of who won the election.
            var leader = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var seeds = (leader.App, leader.App == hosts[2].App ? hosts[0].App : hosts[2].App);
            await EnrollHostAsync(seeds, applicant, token);
            var extra = await VerifyExpansionAsync(seeds, catalog.Current!.Ranges!.Revision, token, (hosts[0].App, hosts[1].App, joined));
            await (catalog, extra).WaitUntilAsync(static state => state.catalog.Current!.Groups!.HasProof(state.extra), TimeSpan.FromSeconds(35), TimeProvider.System, token);
            await VerifyJoinedGroupAsync(catalog.Current, applicant, extra, hosts[2].App);
        }

        private static async Task VerifyJoinedGroupAsync(CatalogCheckpoint state, string applicant, Guid extra, ServerApplication excluded)
        {
            var registry = excluded.Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(registry.TryGetLog(extra.ToString("N"), out _)).IsFalse();
            var groups = state.Groups!;
            _ = await Assert.That(groups.Placements.Length).IsEqualTo(4);
            foreach (var placement in groups.Placements)
            {
                _ = await Assert.That(placement.EffectiveVoters.Length).IsEqualTo(3);
                _ = await Assert.That(placement.EffectiveVoters.AsSpan().Contains(applicant)).IsEqualTo(placement.Plan.GroupId == extra);
            }
        }
    }
}
