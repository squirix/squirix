using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Geometry RPCs are authenticated requests for one exact step of an existing decision.</summary>
public sealed class RangeGeometryFrameTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly RangeRoute Parent = new(Id(2), 0, RangeBoundaryCodec.EndOfSpace, Id(3), 1);

    private static readonly RangeChange Change = new(
        Id(4),
        Id(5),
        1,
        1,
        [Parent],
        [Parent with { Id = Id(6), Epoch = 2, End = 10 }, Parent with { Id = Id(7), Epoch = 2, Start = 10 }]);

    private static readonly RangeGeometryRecord Fence = new(Cluster, Change, 4, RangeGeometryStep.Fence, new HandoffLogPosition(5, 2), new HandoffLogPosition(5, 2));

    private static readonly RangeDecision Reserved = new(Change, 4);

    /// <summary>Geometry has a dedicated replication opcode over the authenticated peer channel.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(10_000)]
    public async Task GeometryUsesOwnPeerRoute(CancellationToken token)
    {
        var route = PeerProtocol.Route(PeerOperation.RangeGeometry);
        _ = await Assert.That(route.Path).IsEqualTo(PeerProtocol.Prefix + "replication/RangeGeometry");
        _ = await Assert.That(route.OwnerOperation).IsNull();
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        using var channel = pool.LeaseChannel(NativePeerFixture.Node, token);
        var request = Frame(Reserved);
        var call = channel.Client.SendAsync(PeerOperation.RangeGeometry, request, RangeGeometryFrame.Parser, channel.Token);
        await using var stream = await remote.AcceptTlsAsync(token);
        _ = await Assert.That((await NativePeerFixture.ReadAsync(stream, token)).Operation).IsEqualTo(PeerOperation.RangeGeometry);
        await NativePeerFixture.ReplyAsync(stream, Frame(Reserved, Fence).ToByteArray(), token);
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, Reserved, await call.WaitAsync(token))).IsTrue();
    }

    /// <summary>Even with the same attempt, owner and position, another parent generation cannot provide the barrier.</summary>
    [Test]
    public async Task MergeRejectsMixedGeometryProof()
    {
        var merged = new RangeChange(Change.Plan, Change.Attempt, 1, 1, Change.Successors, [Parent with { Id = Id(8), Epoch = 4 }]);
        var reserve = Reserved with { Change = merged };
        var request = RoundTrip(Frame(reserve));
        var fence = Fence with { Change = merged };
        var response = RoundTrip(Frame(reserve, fence));
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, reserve, response)).IsTrue();
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, reserve, RoundTrip(Frame(Reserved, Fence)))).IsFalse();
        var commit = reserve with { Barrier = fence.Position, Decision = 6, DecisionTerm = 4, Digest = fence.FenceDigest() };
        var apply = fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(7, 3), Decision = new HandoffLogPosition(6, 4) };
        var applied = RoundTrip(Frame(commit, apply));
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(commit), commit, applied)).IsTrue();
        foreach (var i in new[] { 0, 1 })
        {
            var changed = merged with { Parents = merged.Parents.SetItem(i, merged.Parents[i] with { Epoch = 3 }) };
            var other = fence with { Change = changed };
            var mixed = commit with { Digest = other.FenceDigest() };
            _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, reserve, RoundTrip(Frame(reserve, other)))).IsFalse();
            _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(commit), mixed, applied)).IsFalse();
        }
    }

    /// <summary>Authorization is checked before any leader or catalog access can dispatch a mutation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task NonVoterCannotIssueGeometry(CancellationToken token)
    {
        using var root = new TempDirectory("geometry-rpc");
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, Cluster, [Node("a"), Node("b"), Node("c")]);
        var catalog = new CatalogHostState(root, manifest, "a", null);
        await using var leaders = new ReplicaGroupCommitters([], "a", new FixtureRangeLocator(["a", "b", "c"]), TimeProvider.System);
        using var participant = new CatalogHandoffParticipant(catalog, leaders);
        var exception = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            participant.ExecuteGeometryAsync("other", Frame(Reserved), token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        _ = await Assert.That(exception.StatusCode).IsEqualTo(FrameStatus.PermissionDenied);
        _ = await Assert.That(await participant.ExecuteGeometryAsync("a", Frame(Reserved), token)).IsNull();
        return;

        static CatalogNodeIdentity Node(string name)
        {
            return new CatalogNodeIdentity(
                name,
                Id(name[0]),
                new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"),
                new Uri($"rediss://{name}.example:7100"));
        }
    }

    /// <summary>A new term may return a prior term's committed barrier. A different change may not.</summary>
    [Test]
    public async Task ReplayedResponseRequiresTheExactProof()
    {
        var request = RoundTrip(Frame(Reserved));
        var reply = RoundTrip(Frame(Reserved, Fence));
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, Reserved, reply)).IsTrue();
        var stale = Reserved with { Change = Change with { Plan = Id(90) } };
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, stale, reply)).IsFalse();
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(request, Reserved, Frame(Reserved, Fence, 1))).IsFalse();
        var commit = Reserved with { Barrier = Fence.Position, Digest = Fence.FenceDigest(), Decision = 6, DecisionTerm = 4 };
        var apply = Fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(7, 3), Decision = new HandoffLogPosition(6, 4) };
        var applied = RoundTrip(Frame(commit, apply));
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(commit), commit, applied)).IsTrue();
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(commit), commit, reply)).IsFalse();
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(commit), commit with { DecisionTerm = 5 }, applied)).IsFalse();
        var published = commit with { Published = 8, PublicationTerm = 5, Applied = apply.Position };
        var release = apply with { Step = RangeGeometryStep.Release, Position = new HandoffLogPosition(8, 3), Publication = new HandoffLogPosition(8, 5) };
        var released = RoundTrip(Frame(published, release));
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(published), published, released)).IsTrue();
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(published), published with { Applied = release.Position }, released)).IsFalse();
        var cancelled = Reserved with { Decision = 6, DecisionTerm = 4, Aborted = true };
        var abort = apply with { Step = RangeGeometryStep.Abort, Barrier = default };
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(cancelled), cancelled, RoundTrip(Frame(cancelled, abort)))).IsTrue();
        _ = await Assert.That(CatalogHandoffPeerClient.MatchesGeometry(Frame(cancelled), cancelled, applied)).IsFalse();
    }

    /// <summary>A delayed step, a response or an unrelated change cannot drive the current reservation.</summary>
    [Test]
    public async Task RequestCannotAdvanceAnotherCatalogStep()
    {
        var request = RoundTrip(Frame(Reserved));
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);

        _ = await Assert.That(request.Find(State(Reserved))).IsEqualTo(Reserved);
        _ = await Assert.That(request.Find(State(Reserved) with { ClusterId = Id(99) })).IsNull();
        _ = await Assert.That(request.Find(State(Reserved with { Change = Change with { Attempt = Id(14) } }))).IsNull();
        _ = await Assert.That(request.Find(State(Reserved with { Change = Change with { Successors = [Change.Successors[0]] } }))).IsNull();
        _ = await Assert.That(request.Find(State(Reserved with { Reservation = 5 }))).IsNull();
        _ = await Assert.That(request.Find(State(Reserved with { Decision = 6 }))).IsNull();
        _ = await Assert.That(request.Find(State(Reserved with { Released = 9 }))).IsNull();
        _ = await Assert.That(Frame(Reserved, Fence).Find(State(Reserved))).IsNull();
        var bytes = request.ToByteArray();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangeGeometryFrame.Parser.ParseFrom(input.AsSpan(0, input.Length - 1)));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangeGeometryFrame.Parser.ParseFrom([.. input, 0]));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangePeerFrame.Parser.ParseFrom(input));
        return;

        CatalogCheckpoint State(RangeDecision proof)
        {
            return new CatalogCheckpoint(Cluster, 10, null)
            {
                Ranges = new RangeCatalogState(10, [Parent], metadata with { Decisions = [proof] }),
            };
        }
    }

    /// <summary>Checks that split observation is bound to fence.</summary>
    /// <param name="separable">Whether the keys can be separated by hash.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SplitObservationIsBoundToFence(bool separable)
    {
        var observed = RoundTrip(Frame(Reserved, Fence, separable: separable));
        bool? expected = separable;
        _ = await Assert.That(observed.Separable).IsEqualTo(expected);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(separable, static input => _ = Frame(Reserved, separable: input).ToByteArray());
        var committed = Reserved with { Barrier = Fence.Position, Decision = 6, DecisionTerm = 4, Digest = Fence.FenceDigest() };
        var apply = Fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(7, 3), Decision = new HandoffLogPosition(6, 4) };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (committed, apply, separable),
            static state => _ = Frame(state.committed, state.apply, separable: state.separable).ToByteArray());
    }

    private static RangeGeometryFrame Frame(RangeDecision proof, RangeGeometryRecord? item = null, ulong term = 3, bool? separable = null) => new()
    {
        Cluster = Cluster,
        Group = Parent.Owner,
        Attempt = proof.Change.Attempt,
        Reservation = proof.Reservation,
        Decision = proof.Decision,
        Published = proof.Published,
        Term = item == null ? 0 : term,
        Record = item,
        Separable = separable,
    };

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static RangeGeometryFrame RoundTrip(RangeGeometryFrame frame) => RangeGeometryFrame.Parser.ParseFrom(frame.ToByteArray());
}
