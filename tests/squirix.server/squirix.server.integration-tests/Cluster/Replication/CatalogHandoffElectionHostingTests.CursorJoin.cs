using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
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
            var manifest = new GenesisManifest(1, Guid.NewGuid(), [.. voters]);
            var path = Path.Join(directory, "genesis.json");
            var hosts = new (ServerApplication App, Uri Address)[voters.Length];
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                var network = new ReplicaNetworkFaults();
                var control = new CursorHosts((owned, nodes[..3], peers), (path, directory), (hosts, voters, network, true));
                await control.StartAllAsync(token);
                var catalog = hosts[0].App.Services.Require<CatalogHostState>();
                await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(35), TimeProvider.System, token);
                var settings = new SquirixServerJoinOptions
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
                var target = await StableTargetAsync(catalog, applicant.NodeId, token);
                await RunAsync(hosts, (network, control), schedule, token, target);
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
                foreach (var voter in manifest.Voters)
                    ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
                ListenPortPool.IntegrationTests.ReleasePort(applicant.RespAddress.Port);
            }
        }

        private static async Task<Guid> StableTargetAsync(CatalogHostState catalog, string applicant, CancellationToken token)
        {
            var group = CatalogInitialPlacement.GroupIdFor(catalog.Current!.ClusterId, applicant);
            await (catalog, group).WaitUntilAsync(
                static state => state.catalog.Current?.Groups?.HasProof(state.group) == true,
                TimeSpan.FromSeconds(35),
                TimeProvider.System,
                token);
            var view = catalog.Current;
            _ = await Assert.That(view.Groups!.Placements.Length).IsEqualTo(4);
            foreach (var placement in view.Groups.Placements)
                _ = await Assert.That(placement.EffectiveVoters.Length).IsEqualTo(3);

            // Learner promotion changes the first range. Both cursor participants retain the three original voters.
            var slots = view.Slots!;
            var source = slots.Find(RedisHashSlot.GetSlot(Prefix)).GroupId;
            _ = await Assert.That(source).IsNotEqualTo(slots.Ranges[0].GroupId);
            _ = await Assert.That(view.Groups.FindPlacement(source)!.EffectiveVoters.AsSpan().Contains(applicant)).IsFalse();
            foreach (var range in slots.Ranges)
            {
                if (range.GroupId != slots.Ranges[0].GroupId && range.GroupId != source)
                {
                    _ = await Assert.That(view.Groups.FindPlacement(range.GroupId)!.EffectiveVoters.AsSpan().Contains(applicant)).IsFalse();
                    return range.GroupId;
                }
            }

            throw new InvalidOperationException("The cursor requires two independent groups outside the learner placement.");
        }
    }
}
