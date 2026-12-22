using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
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

/// <summary>Exercises the operator path with real elections, background workers and one acknowledged key.</summary>
[NotInParallel]
public sealed class RangeExpansionHostingTests : NodeIntegrationTestBase
{
    [Test]
    public async Task ExpansionMovesRightHalfThroughBackgroundWorkers(CancellationToken token)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(40), TimeProvider.System);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(limit.Token, token);
        var stopping = lifetime.Token;
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var volumes = new TempDirectory("expansion-rf3");
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)], initialGroups: 1);
        var path = Path.Join(volumes, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), stopping);
            await using var a = await StartAsync(0);
            await using var b = await StartAsync(1);
            await using var c = await StartAsync(2);
            await ExerciseAsync([a, b, c], manifest, stopping);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }

        Task<ServerApplication> StartAsync(int i) => StartVoterAsync(owned, (nodes[i], peers), path,
            Path.Join(volumes, nodes[i].NodeId), stopping, configuration: (manifest.Voters[i].RespAddress, null, null, null));
    }

    private static async Task ExerciseAsync(ServerApplication[] hosts, GenesisManifest manifest, CancellationToken token)
    {
        const ulong cut = 1UL << 63;
        var catalogs = hosts.Select(host => host.Services.Require<CatalogHostState>()).ToArray();
        await catalogs.WaitUntilAsync(static states => states.All(c => c.Current?.Ranges is { Revision: > 0 }), token);
        var parent = catalogs[0].Current!.Ranges!.Routes.Single();
        var right = parent with { Start = cut };
        var key = KeyInRange(in right, "right-half");
        var source = await LeaderAsync(parent.Owner.ToString("N"));
        using (var channel = CreateBinaryChannel(source.Local.NativeAddress))
            await VerifyWriteAsync(new CacheWireClient(channel), key, token);

        var coordinator = await LeaderAsync(CatalogLogCommand.GroupId);
        var worker = coordinator.Host.Services.All<INodeService>().OfType<RangePlacementWorker>().Single();
        var operation = Guid.NewGuid();
        var declared = await worker.DeclareGroupAsync(manifest.ClusterId, operation, "n2", ["n1", "n2", "n3"], token);
        _ = await Assert.That(declared).IsNotNull();
        var target = declared!.Value;
        _ = await Assert.That(target).IsNotEqualTo(parent.Owner);
        await catalogs.WaitUntilAsync(states => states.All(c => c.Current?.Groups?.FindPlacement(target)?.Proof != null), token);
        _ = await LeaderAsync(target.ToString("N"));
        var policy = await worker.ReadPolicyAsync(token);
        policy.ObserveOnly = false;
        policy.Split = true;
        policy.Transfer = true;
        _ = await Assert.That(await worker.ApplyPolicyAsync(policy, token)).IsTrue();
        var snapshot = await worker.ReadPolicyAsync(token);
        _ = await Assert.That(await worker.ExpandAsync(snapshot, target, token)).IsTrue();

        try
        {
            await catalogs.WaitUntilAsync(static states => states.All(c => c.Current?.Ranges?.Metadata.Expansion is { Completed: > 0 }),
                TimeSpan.FromSeconds(25), TimeProvider.System, token);
        }
        catch (TimeoutException error)
        {
            var reports = hosts.Select((host, i) =>
            {
                var view = catalogs[i].Current;
                var ranges = view?.Ranges;
                var metadata = host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId);
                var pressure = metadata == null ? "no-authority" :
                    (CatalogHandoffLoad.ObserveGroup(metadata) | host.Services.Require<CatalogHandoffLoad>().ObserveProcess()).ToString();
                var decisions = ranges == null ? "no-map" : string.Join(",", ranges.Metadata.Decisions.Select(
                    step => $"{step.Reservation}/{step.Decision}/{step.Published}/{step.Released}"));
                return $"{catalogs[i].LocalNodeId} catalog={view?.Revision} map={ranges?.Revision} " +
                    $"pressure={pressure} complete={ranges?.Metadata.Expansion?.Completed} steps=[{decisions}]";
            });
            throw new TimeoutException($"Expansion {operation:N} stalled. {string.Join("; ", reports)}", error);
        }
        var expected = catalogs[0].Current!.Ranges!;
        foreach (var catalog in catalogs)
        {
            var state = catalog.Current!;
            var map = state.Ranges!;
            _ = await Assert.That(map.Metadata.Expansion).IsEqualTo(expected.Metadata.Expansion);
            _ = await Assert.That(map.Metadata.Expansion!.Target).IsEqualTo(target);
            _ = await Assert.That(map.Metadata.Expansion.Plan).IsEqualTo(operation);
            _ = await Assert.That(map.Revision).IsEqualTo(expected.Revision);
            _ = await Assert.That(map.Routes.AsSpan().SequenceEqual(expected.Routes.AsSpan())).IsTrue();
            _ = await Assert.That(map.Routes.Length).IsEqualTo(2);
            var left = map.Routes[0];
            var moved = map.Routes[1];
            _ = await Assert.That((left.Start, left.End, left.Owner, left.Epoch)).IsEqualTo((0UL, (UInt128)cut, parent.Owner, parent.Epoch + 1));
            _ = await Assert.That((moved.Start, moved.End, moved.Owner, moved.Epoch)).IsEqualTo((cut, RangeBoundaryCodec.EndOfSpace, target, parent.Epoch + 2));
            _ = await Assert.That(map.Metadata.Overlays.IsEmpty).IsTrue();
            _ = await Assert.That(NativeRangeAuthority.HasPendingChanges(state)).IsFalse();
            var steps = map.Metadata.Decisions.Where(item => item.Change.Plan == operation).ToArray();
            _ = await Assert.That(steps.Any(item => item.Change.Successors.Length == 2)).IsTrue();
            _ = await Assert.That(steps.Any(item => item.Change.IsTransfer)).IsTrue();
            foreach (var step in steps)
                _ = await Assert.That(!step.Aborted && step.Published > step.Decision && step.Released > step.Published).IsTrue();
        }

        var destination = await LeaderAsync(target.ToString("N"));
        var current = destination.Host.Services.Require<CatalogHostState>().Current!;
        _ = await Assert.That(NativeRangeAuthority.TryResolve(current, "default", key, out var owner)).IsTrue();
        _ = await Assert.That(owner.Parent).IsEqualTo(expected.Routes[1]);
        using var reader = CreateBinaryChannel(destination.Local.NativeAddress);
        var read = await reader.ExchangeAsync(BinaryOperation.ClusterCall, new ClusterDirectCall
        {
            Hint = owner.Hint(manifest.ClusterId, destination.Term),
            Operation = BinaryOperation.GetValue,
            PayloadMessage = new GetValueAsyncRequest { CacheName = "default", Key = key },
        }, GetValueAsyncResponse.Parser, null, token);
        _ = await Assert.That(read.Found).IsTrue();
        _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");

        async Task<(ServerApplication Host, CatalogNodeIdentity Local, ulong Term)> LeaderAsync(string group)
        {
            (ServerApplication Host, CatalogNodeIdentity Local, ulong Term) result = default;
            await hosts.WaitUntilAsync(all =>
            {
                for (int i = 0; i < all.Length; i++)
                {
                    if (all[i].Services.Require<ReplicaGroupCommitters>().FindAuthorized(group)?.Tenure is { Authorized: true } tenure)
                    {
                        result = (all[i], manifest.Voters[i], tenure.Term);
                        return true;
                    }
                }

                return false;
            }, token);
            return result;
        }
    }
}
