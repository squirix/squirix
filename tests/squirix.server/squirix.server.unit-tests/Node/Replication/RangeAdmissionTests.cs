using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Range membership and its persisted mirror agree on the same peer contract.</summary>
public sealed class RangeAdmissionTests
{
    /// <summary>Four data voters retain a separate three-voter catalog and reject an incorrect joining width.</summary>
    [Test]
    public async Task FourVotersRequireThreeMatchingSurvivors()
    {
        var seed = Manifest();
        var fourth = Node("d", 4);
        var budget = seed.PlacementBudget!;
        var manifest = (seed with
        {
            DataMembers = [fourth],
            PlacementBudget = budget with
            {
                ReplicaCount = 4,
                MinimumDomains = 4,
                MinimumSurvivors = 3,
                Hosts = budget.Hosts.Add(Host(fourth)),
            },
        }).Canonicalize();
        _ = await Assert.That(manifest.Voters.Length).IsEqualTo(3);
        _ = await Assert.That(manifest.DataReplicaCount).IsEqualTo(4);
        var plans = RangeGroupAdmission.Initial(manifest);
        _ = await Assert.That(plans[0].Voters.Length).IsEqualTo(4);
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var request = CatalogJoinRequest.ForRange(manifest.ClusterId, Id(10), Node("e", 5), 4);
        _ = await Assert.That(membership.ApplyAdmission(request with { ExpectedReplicaCount = 3 }, "e", 2).Admission).IsNull();
        _ = await Assert.That(membership.ApplyAdmission(request, "e", 2).Admission).IsNotNull();
    }

    /// <summary>No preview, foreign, malformed or unauthenticated request can obtain a receipt.</summary>
    [Test]
    public async Task RejectsIncompatibleAdmittedRequests()
    {
        var manifest = Manifest();
        var genesis = CatalogMembership.Bootstrap(manifest, 1);
        var request = CatalogJoinRequest.ForRange(manifest.ClusterId, Id(10), Node("d", 4), 3);
        var (members, admitted) = genesis.ApplyAdmission(request, "d", 2);
        _ = await Assert.That(admitted).IsNotNull();
        _ = await Assert.That(members.ApplyAdmission(request, "d", 3).Admission).IsEqualTo(admitted);
        _ = await Assert.That(members.FindReceipt(request, "c")).IsNull();
        foreach (var invalid in new[]
                 {
                     request with { ProtocolVersion = 1, Agreement = null },
                     request with { ProtocolVersion = 1 },
                     request with { ExpectedReplicaCount = 0 },
                     request with { ExpectedReplicaCount = 5 },
                     request with { Agreement = null },
                     request with { Agreement = Convert.ToHexString(RangeVolume.Agreement(Id(11))) },
                     request with { Agreement = "00" + request.Agreement![2..] },
                 })
        {
            _ = await Assert.That(genesis.ApplyAdmission(invalid, "d", 2).Admission).IsNull();
            _ = await Assert.That(members.FindReceipt(invalid, "d")).IsNull();
        }
    }

    /// <summary>A fresh node must support the complete CP policy before creating a request.</summary>
    [Test]
    public void RejectsUnsafeJoinPolicy()
    {
        CatalogHosting.RequireRangeJoinPolicy(Options(3));
        CatalogHosting.RequireRangeJoinPolicy(Options(4));
        CatalogHosting.RequireRangeJoinPolicy(Options(5));
        foreach (var invalid in new[] { Options(1), Options(2), Options(6), Options(3, false), Options(5, failover: false), Options(3, reads: false) })
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(invalid, static item => CatalogHosting.RequireRangeJoinPolicy(item));
        return;

        static TopologyOptions Options(int count, bool replication = true, bool failover = true, bool reads = true)
        {
            return new TopologyOptions(Array.Empty<ServerPeer>())
            {
                ReplicaCount = count,
                ReplicationEnabled = replication,
                AutomaticFailoverEnabled = failover,
                QuorumReadsEnabled = reads,
            };
        }
    }

    /// <summary>A range join persists only a matching receipt, then restores the committed range view.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RestartsFromAuthenticatedRangeCheckpoint(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-admission");
        var manifest = Manifest();
        using var volume = await RangeVolume.OpenAsync(directory, manifest.ClusterId, token);
        var store = new CatalogJoinStore(volume.DataDirectory, true);
        var request = await store.PrepareAsync(manifest.ClusterId, Node("d", 4), token, 3);
        await RejectAsync(store.PrepareAsync(manifest.ClusterId, Node("d", 4), token, 5), token);
        await using var wire = new MemoryStream();
        await CatalogJoinWire.WriteRequestAsync(wire, request, token);
        wire.Position = 0;
        var received = await CatalogJoinWire.ReadRequestAsync(wire, token);
        _ = await Assert.That(received).IsEqualTo(request);
        _ = await Assert.That(received.Agreement).IsEqualTo(Convert.ToHexString(RangeVolume.Agreement(manifest.ClusterId)));
        var (members, admission) = CatalogMembership.Bootstrap(manifest, 1).ApplyAdmission(received, "d", 2);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])
        {
            Budget = manifest.PlacementBudget,
            NamespaceQuota = RangeNamespaceQuota.From(manifest),
        };
        var checkpoint = new CatalogCheckpoint(manifest.ClusterId, 2, members) { Ranges = new RangeCatalogState(0, [], metadata) };
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, admission, manifest, CatalogCheckpointStore.Pack(checkpoint))
        {
            Agreement = received.Agreement,
        };
        wire.Position = 0;
        await CatalogJoinWire.WriteReplyAsync(wire, reply, token);
        wire.Position = 0;
        var response = await CatalogJoinWire.ReadReplyAsync(wire, token);
        await RejectAsync(store.CompleteAsync(response with { Agreement = null }, token), token);
        await RejectAsync(store.CompleteAsync(response with { Checkpoint = null }, token), token);
        var missingQuota = checkpoint with { Ranges = new RangeCatalogState(0, [], metadata with { NamespaceQuota = null }) };
        await RejectAsync(store.CompleteAsync(response with { Checkpoint = CatalogCheckpointStore.Pack(missingQuota) }, token), token);
        _ = await Assert.That(await store.ReadReceiptAsync(token)).IsNull();
        var latest = response with { Checkpoint = CatalogCheckpointStore.Pack(checkpoint with { Revision = 3 }) };
        var receipt = await store.CompleteAsync(latest, token);
        var persisted = await new CatalogCheckpointStore(volume.DataDirectory, rangeFormat: true).ReadAsync(token);
        _ = await Assert.That(persisted!.Revision).IsEqualTo(3UL);

        // Recreate the crash boundary after the checkpoint rename and before receipt publication.
        File.Delete(Path.Join(volume.DataDirectory, CatalogJoinStore.ReceiptName));
        var retry = new CatalogJoinStore(volume.DataDirectory, true);
        _ = await Assert.That(await retry.PrepareAsync(manifest.ClusterId, Node("d", 4), token, 3)).IsEqualTo(request);
        _ = await Assert.That((await retry.CompleteAsync(response, token)).Admission).IsEqualTo(receipt.Admission);
        var restored = await store.ReadReceiptAsync(token);
        var reopened = new CatalogJoinedReplica(new CatalogCheckpointStore(volume.DataDirectory, rangeFormat: true), restored!);
        await reopened.RestoreAsync(token);
        _ = await Assert.That(reopened.Current!.Revision).IsEqualTo(3UL);
        await RejectAsync(reopened.InstallAsync(response with { Agreement = "00" }, token), token);
        _ = await Assert.That(reopened.Current.Membership!.FindReceipt(request, "d")).IsEqualTo(admission);
        _ = await Assert.That(reopened.Current.Ranges).IsNotNull();
    }

    private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) => new(
        node.NodeId,
        node.Incarnation,
        node.NodeId,
        node.NodeId,
        true,
        64,
        32,
        new RangePlacementResources(100, 100, 100, 100, 100),
        default,
        new RangePlacementResources(1, 1, 1, 1, 1));

    private static Guid Id(int index) => new(index, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static GenesisManifest Manifest()
    {
        var hosts = new[] { Node("a", 1), Node("b", 2), Node("c", 3) };
        var budget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(hosts[0]), Host(hosts[1]), Host(hosts[2])]);
        return new GenesisManifest(2, Id(9), [.. hosts]) { InitialGroups = 1, PlacementBudget = budget }.Canonicalize();
    }

    private static CatalogNodeIdentity Node(string node, int incarnation) => new(
        node,
        Id(incarnation),
        new Uri($"https://{node}.example:5100"),
        new Uri($"https://{node}.example:6000"),
        new Uri($"rediss://{node}.example:7200"));

    private static async Task RejectAsync(Task attempt, CancellationToken token) =>
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(attempt, TimeSpan.FromSeconds(10), TimeProvider.System, token);
}
