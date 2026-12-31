using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises the operator path with real elections, background workers and acknowledged keys on both sides of the cut.</summary>
public sealed class RangeExpansionHostingTests : NodeIntegrationTestBase
{
    /// <summary>Verifies workers expand ownership into the right half of the range.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WorkersExpandRightHalf(CancellationToken token)
    {
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(40), TimeProvider.System);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(limit.Token, token);
        var stopping = lifetime.Token;
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        using var volumes = new TempDirectory("expansion-rf3");
        var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)], 1);
        var path = Path.Join(volumes, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), stopping);
            await using var a = await StartVoterAsync(
                owned,
                (nodes[0], peers),
                path,
                Path.Join(volumes, nodes[0].NodeId),
                stopping,
                configuration: (manifest.Voters[0].RespAddress, null, null, null));
            await using var b = await StartVoterAsync(
                owned,
                (nodes[1], peers),
                path,
                Path.Join(volumes, nodes[1].NodeId),
                stopping,
                configuration: (manifest.Voters[1].RespAddress, null, null, null));
            await using var c = await StartVoterAsync(
                owned,
                (nodes[2], peers),
                path,
                Path.Join(volumes, nodes[2].NodeId),
                stopping,
                configuration: (manifest.Voters[2].RespAddress, null, null, null));
            await ExerciseAsync([a, b, c], manifest, stopping);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }

    private static string DescribePressure(ServerApplication host)
    {
        var metadata = host.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId);
        if (metadata == null)
            return "no-authority";

        var load = host.Services.Require<CatalogHandoffLoad>();
        var pressure = load.ObserveGroup(metadata) | load.ObserveProcess();
        return metadata.HandoffDurability is IJournalCoordinator journal
            ? $"{pressure} refused={metadata.AppendProgress().Refused} slow={metadata.LocalAppends.HasSlowDurability}" +
              $" highWater={journal.AtHighWater} appends={journal.AppendedOps} latencyMs={journal.RecentAppendLatencyMs} journalBusy={load.JournalBusy(journal)}"
            : $"{pressure} journal=absent";
    }

    private static async Task<Guid> DeclareAsync(Clustering.Cluster cluster, GenesisManifest manifest, Guid operation, CancellationToken token)
    {
        _ = await Assert.That(cluster.Capabilities.SupportsDynamicCluster).IsTrue();
        var first = VoterAt(0);
        var second = VoterAt(1);
        var third = VoterAt(2);
        var accepted = await cluster.SubmitCreateGroupAsync(Request("n2", first, third), token);
        _ = await Assert.That(accepted.Outcome).IsEqualTo(CommandOutcome.Accepted);
        var target = accepted.Operation!.GroupId!.Value;
        var retry = await cluster.SubmitCreateGroupAsync(Request("n2", third, first), token);
        _ = await Assert.That(retry.Operation?.OperationRef).IsEqualTo(accepted.Operation.OperationRef);
        var conflict = await cluster.SubmitCreateGroupAsync(Request("n1", first, third), token);
        _ = await Assert.That(conflict.Code).IsEqualTo(CommandCode.OperationConflict);
        var stale = new NodeReference { NodeId = first.NodeId, Incarnation = Guid.NewGuid() };
        var changed = await cluster.SubmitCreateGroupAsync(Request("n2", stale, third), token);
        _ = await Assert.That(changed.Code).IsEqualTo(CommandCode.OperationConflict);
        return target;

        NodeReference VoterAt(int index)
        {
            return new NodeReference { NodeId = manifest.Voters[index].NodeId, Incarnation = manifest.Voters[index].Incarnation };
        }

        CreateGroupRequest Request(string preferred, NodeReference left, NodeReference right)
        {
            return new CreateGroupRequest
            {
                ClusterId = manifest.ClusterId,
                OperationId = operation,
                PreferredLeaderId = preferred,
                Voters = [left, second, right],
            };
        }
    }

    private static async Task<(ExpandRequest Request, string Reference)> StartExpansionAsync(
        Clustering.Cluster cluster,
        Guid target,
        Guid operation,
        CancellationToken token)
    {
        var policy = (await cluster.GetPlacementAsync(token)).Policy!;
        policy.IsObserveOnly = false;
        policy.AllowsRangeSplits = true;
        policy.AllowsRangeTransfers = true;
        _ = await Assert.That((await cluster.SetPlacementPolicyAsync(policy, token)).IsSuccess).IsTrue();
        var snapshot = (await cluster.GetPlacementAsync(token)).Policy!;
        var request = new ExpandRequest
        {
            ClusterId = snapshot.ClusterId,
            ExpectedCatalogRevision = snapshot.CatalogRevision,
            ExpectedPolicyRevision = snapshot.PolicyRevision,
            TargetGroupId = target,
        };
        var accepted = await cluster.SubmitExpandAsync(request, token);
        _ = await Assert.That(accepted.Outcome).IsEqualTo(CommandOutcome.Accepted);
        _ = await Assert.That(accepted.Operation?.OperationId).IsEqualTo(operation);
        _ = await Assert.That((await cluster.SubmitExpandAsync(request, token)).Operation?.OperationRef).IsEqualTo(accepted.Operation!.OperationRef);
        return (request, accepted.Operation.OperationRef);
    }

    private static async Task ExerciseAsync(ServerApplication[] hosts, GenesisManifest manifest, CancellationToken token)
    {
        var catalogs = Array.ConvertAll(hosts, static host => host.Services.Require<CatalogHostState>());
        await catalogs.WaitUntilAsync(static states => Array.TrueForAll(states, static c => c.Current?.Ranges is { Revision: > 0 }), token);
        var routes = catalogs[0].Current!.Ranges!.Routes;
        _ = await Assert.That(routes.Length).IsEqualTo(1);
        var parent = routes[0];
        const ulong cut = 1UL << 63;
        var right = parent with { Start = cut };
        var key = KeyInRange(in right, "right-half");
        var left = parent with { End = cut };
        var retained = KeyInRange(in left, "left-half");
        var (_, source, _) = await LeaderAsync(hosts, manifest, parent.Owner.ToString("N"), token);
        using (var channel = CreateBinaryChannel(source.NativeAddress))
        {
            var writer = new CacheWireClient(channel);
            await VerifyWriteAsync(writer, key, token);
            await VerifyWriteAsync(writer, retained, token);
        }

        var (coordinator, _, _) = await LeaderAsync(hosts, manifest, CatalogLogCommand.GroupId, token);
        var operation = Guid.NewGuid();
        await using var handle = new SquirixServer.ApplicationHandle(coordinator);
        await using var server = new SquirixServer(handle);
        var target = await DeclareAsync(server.Cluster, manifest, operation, token);
        _ = await Assert.That((await server.Cluster.GetGroupAsync(target, token)).Group?.GroupId).IsEqualTo(target);
        _ = await Assert.That(target).IsNotEqualTo(parent.Owner);
        await (catalogs, target).WaitUntilAsync(
            static s =>
            {
                foreach (var catalog in s.catalogs)
                {
                    if (catalog.Current?.Groups?.FindPlacement(s.target)?.Proof == null)
                        return false;
                }

                return true;
            },
            token);
        _ = await LeaderAsync(hosts, manifest, target.ToString("N"), token);
        var (request, reference) = await StartExpansionAsync(server.Cluster, target, operation, token);
        await WaitForExpansionAsync(hosts, catalogs, operation, token);
        var completed = await server.Cluster.ExpandAsync(request, token);
        _ = await Assert.That(completed.Outcome).IsEqualTo(CommandOutcome.Completed);
        _ = await Assert.That(completed.Operation?.OperationRef).IsEqualTo(reference);
        var expected = catalogs[0].Current!.Ranges!;
        await VerifyExpansionAsync(catalogs, parent, expected, target, operation);
        var (_, retainedLeader, _) = await LeaderAsync(hosts, manifest, parent.Owner.ToString("N"), token);
        using (var connection = CreateBinaryChannel(retainedLeader.NativeAddress))
            await VerifyReadAsync(new CacheWireClient(connection), retained, token);
        await VerifyMovedAsync(hosts, manifest, expected, target, key, token);
    }

    private static async Task VerifyMovedAsync(ServerApplication[] hosts, GenesisManifest manifest, RangeCatalogState expected, Guid target, string key, CancellationToken token)
    {
        var (destination, local, term) = await LeaderAsync(hosts, manifest, target.ToString("N"), token);
        var current = destination.Services.Require<CatalogHostState>().Current!;
        _ = await Assert.That(NativeRangeAuthority.TryResolve(current, "default", key, out var owner)).IsTrue();
        _ = await Assert.That(owner.Parent).IsEqualTo(expected.Routes[1]);
        using var reader = CreateBinaryChannel(local.NativeAddress);
        var read = await reader.ExchangeAsync(
            BinaryOperation.ClusterCall,
            new ClusterDirectCall
            {
                Hint = owner.Hint(manifest.ClusterId, term),
                Operation = BinaryOperation.GetValue,
                PayloadMessage = new GetValueAsyncRequest { CacheName = "default", Key = key },
            },
            GetValueAsyncResponse.Parser,
            null,
            token);
        _ = await Assert.That(read.Found).IsTrue();
        _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
    }

    private static async Task<(ServerApplication Host, CatalogNodeIdentity Local, ulong Term)> LeaderAsync(
        ServerApplication[] hosts,
        GenesisManifest manifest,
        string group,
        CancellationToken token)
    {
        (ServerApplication Host, CatalogNodeIdentity Local, ulong Term) result = default;
        await hosts.WaitUntilAsync(
            all =>
            {
                for (var i = 0; i < all.Length; i++)
                {
                    if (all[i].Services.Require<ReplicaGroupCommitters>().FindAuthorized(group)?.Tenure is { Authorized: true } tenure)
                    {
                        result = (all[i], manifest.Voters[i], tenure.Term);
                        return true;
                    }
                }

                return false;
            },
            token);
        return result;
    }

    private static async Task VerifyExpansionAsync(CatalogHostState[] catalogs, RangeRoute parent, RangeCatalogState expected, Guid target, Guid operation)
    {
        const ulong cut = 1UL << 63;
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
            _ = await Assert.That(map.Metadata.Decisions.Length).IsEqualTo(1);
            _ = await Assert.That(map.Metadata.Decisions[0].Change.IsSplitTransfer).IsTrue();
            _ = await Assert.That(map.Metadata.Retired.Length).IsEqualTo(1);
            _ = await Assert.That(map.Metadata.Retired[0]).IsEqualTo(parent.Id);
            _ = await Assert.That(NativeRangeAuthority.HasPendingChanges(state)).IsFalse();
            var split = false;
            var transfer = false;
            foreach (var step in map.Metadata.Decisions)
            {
                if (step.Change.Plan != operation)
                    continue;

                split |= step.Change.Successors.Length == 2;
                transfer |= step.Change.IsTransfer;
                _ = await Assert.That(!step.Aborted && step.Published > step.Decision && step.Released > step.Published).IsTrue();
            }

            _ = await Assert.That(split).IsTrue();
            _ = await Assert.That(transfer).IsTrue();
        }
    }

    private static async Task WaitForExpansionAsync(ServerApplication[] hosts, CatalogHostState[] catalogs, Guid operation, CancellationToken token)
    {
        try
        {
            await catalogs.WaitUntilAsync(
                static states => Array.TrueForAll(states, static c => c.Current?.Ranges?.Metadata.Expansion is { Completed: > 0 }),
                TimeSpan.FromSeconds(25),
                TimeProvider.System,
                token);
        }
        catch (TimeoutException error)
        {
            var reports = new string[hosts.Length];
            for (var i = 0; i < hosts.Length; i++)
            {
                var host = hosts[i];
                var view = catalogs[i].Current;
                var ranges = view?.Ranges;
                var pressure = DescribePressure(host);
                var decisions = "no-map";
                if (ranges != null)
                {
                    var details = new List<string>();
                    foreach (var step in ranges.Metadata.Decisions)
                        details.Add($"{step.Reservation}/{step.Decision}/{step.Published}/{step.Released}");
                    decisions = string.Join(',', details);
                }

                reports[i] = $"{catalogs[i].LocalNodeId} catalog={view?.Revision} map={ranges?.Revision} " +
                             $"pressure={pressure} complete={ranges?.Metadata.Expansion?.Completed} steps=[{decisions}]";
            }

            throw new TimeoutException($"Expansion {operation:N} stalled. {string.Join("; ", reports)}", error);
        }
    }
}
