using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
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
    private static class MetadataOutage
    {
        internal static async Task VerifyAsync(CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-outage-frozen-range");
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                await using var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token, network.Bind("n1"));
                await using var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token, network.Bind("n2"));
                await using var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token, network.Bind("n3"));
                await VerifyElectionAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, token);
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
            }
        }

        private static bool NoCatalogAuthority((ServerApplication App, Uri Address)[] hosts)
        {
            foreach (var (app, _) in hosts)
            {
                if (app.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) != null)
                    return false;
            }

            return true;
        }

        private static async Task VerifyElectionAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            const string key = "acknowledged{metadata-outage-frozen}";
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
            var topology = catalog.Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(topology, "default", key, out var route)).IsTrue();
            var owner = route.Parent;
            var target = Other(topology.Groups!, owner.Owner);
            var separate = IndependentRoute(topology.Ranges!, owner.Owner, target);
            var stationaryKey = KeyInRange(in separate, "unrelated");
            var group = separate.Owner.ToString("N");
            var movers = (Source: owner.Owner.ToString("N"), Target: target.ToString("N"));
            var original = await FindLeaderAsync(hosts, group, null, token);
            await VerifyWriteAtAsync(original.Address, stationaryKey, token);
            var source = await FindLeaderAsync(hosts, movers.Source, null, token);
            await VerifyWriteAtAsync(source.Address, key, token);

            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var id = await CursorHandoff.ReserveRangeAsync(metadata, owner, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Sealed, token);
            var frozen = metadata.App.Services.Require<CatalogHostState>().Current!;
            await (Hosts: hosts, frozen.Revision).WaitUntilAsync(static state => HasAppliedCatalog(state.Hosts, state.Revision), token);
            network.Isolate();
            await hosts.WaitUntilAsync(static current => NoCatalogAuthority(current), token);
            await original.App.DisposeAsync();
            var elected = await FindLeaderAsync(hosts, group, original.App, token);
            _ = await Assert.That(elected.Term).IsGreaterThan(original.Term);
            await VerifyStationaryAsync(elected.Address, stationaryKey, token);
            var frozenPair = await CreateRace.FindAsync(hosts, movers, original.App, token);
            await CreateRace.WaitForViewsAsync(frozenPair, frozen.Revision, token);
            await CreateRace.VerifyAsync(frozenPair, ("metadata-outage", owner.Epoch, owner.Epoch), (null, null), KeyInRange(in owner, "metadata-outage"), null, token);
            var stalled = elected.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(RangeHandoffProof.Find(stalled, id)?.Decision).IsEqualTo(0UL);

            network.Heal();
            var receiver = await TransferRunner.ResumeRangeAsync(hosts, original.App, id, frozen.Revision, key, token);
            await VerifyValueAsync(receiver.Address, key, "catalog-ready", token);
            await VerifyValueAsync(elected.Address, stationaryKey, "without-metadata", token);
        }

        private static async Task VerifyStationaryAsync(Uri address, string key, CancellationToken token)
        {
            await VerifyValueAsync(address, key, "catalog-ready", token);
            using var channel = CreateBinaryChannel(address);
            var client = new CacheWireClient(channel);
            var write = CreateWrite(key);
            write.Entry = write.Entry.GetValueOrDefault() with { Value = new CacheValue { StringValue = "without-metadata" } };
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(address, key, "without-metadata", token);
        }

        private static async Task VerifyWriteAtAsync(Uri address, string key, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(address);
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);
        }
    }
}
