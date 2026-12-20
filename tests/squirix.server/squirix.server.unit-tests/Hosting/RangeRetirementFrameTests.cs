using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>A drained group can attest an empty applied prefix only at the requested catalog revision.</summary>
public sealed class RangeRetirementFrameTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Owner = Id(2);
    private static readonly Guid Spare = Id(3);
    private static readonly RangeGroupLifecycleProof Request = new(Cluster, Spare, 7, 1, 0, 0, 0, 0);
    private static readonly RangeGroupLifecycleProof Proof = Request with { BarrierIndex = 5, BarrierTerm = 3 };

    /// <summary>A response is bound to the exact group, revision, configuration and cluster.</summary>
    [Test]
    public async Task ReplyCannotCrossAnAuthorityBoundary()
    {
        var request = RoundTrip(Request);
        var reply = RoundTrip(Proof);
        _ = await Assert.That(request.Matches(reply)).IsTrue();
        _ = await Assert.That(reply.Value).IsEqualTo(Proof);
        _ = await Assert.That(reply.IsRequest).IsFalse();
        _ = await Assert.That(request.Matches(request)).IsFalse();
        foreach (var stale in new[]
        {
            Proof with { Cluster = Id(4) }, Proof with { Group = Owner },
            Proof with { Revision = 8 }, Proof with { Configuration = 2 },
        })
            _ = await Assert.That(request.Matches(RoundTrip(stale))).IsFalse();

        foreach (var invalid in new[]
        {
            Proof with { Pending = 1 }, Proof with { RetainedProofs = 1 },
            Proof with { BarrierTerm = 0 }, Proof with { BarrierIndex = 1 },
            Request with { Group = Guid.AllBitsSet }, Request with { Revision = 0 },
        })
            _ = await Assert.That(() => Frame(invalid).ToByteArray()).Throws<InvalidDataException>();

        var bytes = reply.ToByteArray();
        _ = await Assert.That(() => RangeRetirementFrame.Parser.ParseFrom(bytes.AsSpan(0, bytes.Length - 1))).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeRetirementFrame.Parser.ParseFrom([.. bytes, 0])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeGeometryFrame.Parser.ParseFrom(bytes)).Throws<InvalidDataException>();
        bytes[6] = 0;
        _ = await Assert.That(() => RangeRetirementFrame.Parser.ParseFrom(bytes)).Throws<InvalidDataException>();
    }

    /// <summary>Revision equality alone does not permit an active, referenced or already retired group.</summary>
    [Test]
    public async Task RequiresCurrentUnreferencedDrain()
    {
        var manifest = Manifest();
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = new CatalogCheckpoint(Cluster, 6, null, membership)
        {
            Groups = new CatalogGroupDirectory([Placement(Owner, 2), Placement(Spare, 4)], membership, 6),
            Ranges = new RangeCatalogState(6, [new RangeRoute(Id(6), 0, RangeBoundaryCodec.EndOfSpace, Owner, 1)], metadata),
        };
        var draining = RangeGroupLifecycle.Drain(state, Spare, 6, 7);
        var live = RangeGroupLifecycle.Drain(state, Owner, 6, 7);
        var retired = RangeGroupLifecycle.Retire(draining, Proof, 8);
        _ = await Assert.That(Frame(Request).Find(draining)).IsNotNull();
        _ = await Assert.That(Frame(Proof).Find(draining)).IsNull();
        _ = await Assert.That(Frame(Request with { Revision = 6 }).Find(state)).IsNull();
        _ = await Assert.That(Frame(Request with { Group = Owner }).Find(live)).IsNull();
        _ = await Assert.That(Frame(Request with { Revision = 8 }).Find(retired)).IsNull();
        _ = await Assert.That(Frame(Request with { Revision = 8 }).Find(draining)).IsNull();
        _ = await Assert.That(Frame(Request with { Configuration = 2 }).Find(draining)).IsNull();
    }

    /// <summary>Reject unauthorized principals before dispatching to any Raft group.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task OnlyCurrentMetadataVotersCanRequestRetirement(CancellationToken token)
    {
        using var root = new TempDirectory("retirement-rpc");
        var catalog = new CatalogHostState(root, Manifest(), "a", null);
        using var participant = new CatalogHandoffParticipant(catalog, null!, null!, null!);
        var exception = await Assert.That(async () => await participant.ExecuteRetirementAsync("other", Frame(Request), token))
            .Throws<ServerCallException>();
        _ = await Assert.That(exception!.StatusCode).IsEqualTo(FrameStatus.PermissionDenied);
        _ = await Assert.That(await participant.ExecuteRetirementAsync("a", Frame(Request), token)).IsNull();
    }

    /// <summary>Use the authenticated replication channel with a dedicated opcode.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(10_000)]
    public async Task RetirementUsesOwnPeerRoute(CancellationToken token)
    {
        var route = PeerProtocol.Route(PeerOperation.RangeRetirement);
        _ = await Assert.That(route.Path).IsEqualTo(PeerProtocol.Prefix + "replication/RangeRetirement");
        _ = await Assert.That(route.OwnerOperation).IsNull();
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        using var channel = pool.LeaseChannel(NativePeerFixture.Node, token);
        var request = Frame(Request);
        var call = channel.Client.SendAsync(PeerOperation.RangeRetirement, request, RangeRetirementFrame.Parser, channel.Token);
        await using var stream = await remote.AcceptTlsAsync(token);
        _ = await Assert.That((await NativePeerFixture.ReadAsync(stream, token)).Operation).IsEqualTo(PeerOperation.RangeRetirement);
        await NativePeerFixture.ReplyAsync(stream, Frame(Proof).ToByteArray(), token);
        _ = await Assert.That(request.Matches(await call.WaitAsync(token))).IsTrue();
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static RangeRetirementFrame Frame(RangeGroupLifecycleProof value) => new() { Value = value };

    private static RangeRetirementFrame RoundTrip(RangeGroupLifecycleProof value) =>
        RangeRetirementFrame.Parser.ParseFrom(Frame(value).ToByteArray());

    private static GenesisManifest Manifest() =>
        new(GenesisManifest.RangeVersion, Cluster, [Node("a"), Node("b"), Node("c")])
        {
            InitialGroups = 2,
            PlacementBudget = new(1, 3, 256, 3, 2, [Host(Node("a")), Host(Node("b")), Host(Node("c"))]),
        };

    private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) =>
        new(node.NodeId, node.Incarnation, node.NodeId, node.NodeId, true, 64, 32,
            new(100, 100, 100, 100, 100), default, new(1, 1, 1, 1, 1));

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Id(name[0]), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));

    private static CatalogGroupPlacement Placement(Guid group, ulong revision)
    {
        var plan = new CatalogGroupPlan(Id(10 + (int)revision), group, "a", ["a", "b", "c"]);
        return new CatalogGroupPlacement(plan, revision, new CatalogGroupProof(group, plan.OperationId, 2, 2, 1), revision + 1);
    }
}
