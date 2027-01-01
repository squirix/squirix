using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Verifies routing hints can change independently of the committed partition map.</summary>
public sealed class RangeLeaderDirectoryTests
{
    /// <summary>Non-power-of-two splits preserve all unsigned hashes and require distinct ready groups.</summary>
    [Test]
    public async Task InitialCutsUseTheWholeDomain()
    {
        var state = Create();
        var routes = RangeInitialPlacement.Create(state, 9, [Id(1), Id(2), Id(3)], [Id(4), Id(5), Id(6)]);
        _ = await Assert.That(routes[0].Start).IsEqualTo(0UL);
        _ = await Assert.That(routes[1].Start).IsEqualTo(0x5555555555555555UL);
        _ = await Assert.That(routes[2].Start).IsEqualTo(0xAAAAAAAAAAAAAAAAUL);
        _ = await Assert.That(routes[2].End).IsEqualTo(RangeBoundaryCodec.EndOfSpace);
        _ = await Assert.That(RangeRouteMap.TryCreate(state.ClusterId, 9, routes.AsSpan(), out _)).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(state, static item => RangeInitialPlacement.Create(item, 9, [Id(1), Id(1)], [Id(4), Id(5)]));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(state, static item => RangeInitialPlacement.Create(item, 9, [Id(1), Id(2)], [Id(4), Id(4)]));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(state, static item => RangeInitialPlacement.Create(item, 9, [Id(8)], [Id(4)]));
    }

    /// <summary>A learner cannot be used until its final configuration supersedes the earlier voters.</summary>
    [Test]
    public async Task PromotionReplacesTheEffectiveVoterSet()
    {
        var state = Create();
        var hint = new ReferenceLeaderHint(state.ClusterId, Id(1), 1, 4, state.Membership!.FindNode("alpha")!);
        var learner = hint with { Node = state.Membership.FindNode("delta")! };
        var original = ReferenceLeaderDirectory.Create(state);
        _ = await Assert.That(original.Observe(learner).TryGet(Id(1), out _)).IsFalse();
        var placements = state.Groups!.Placements;
        var promotion = new CatalogLearnerAssignment(
            new CatalogLearnerPlan(Id(30), Id(1), "delta", "alpha"),
            9,
            new CatalogLearnerProof(Id(1), Id(30), 4, 8),
            10,
            new CatalogLearnerPromotion(Id(1), Id(30), 10, 5),
            11);
        var updated = placements.SetItem(0, placements[0] with { Learner = promotion });
        var next = original.Observe(hint).Refresh(
            state with
            {
                Revision = 11,
                Groups = new CatalogGroupDirectory(updated, state.Membership, 11),
            });
        _ = await Assert.That(next.Observe(hint with { Configuration = 10, Term = 5 }).TryGet(Id(1), out _)).IsFalse();
        _ = await Assert.That(next.Observe(learner with { Configuration = 10, Term = 5 }).TryGet(Id(1), out _)).IsTrue();
    }

    /// <summary>Stale terms, conflicting leaders and malformed hints cannot reintroduce a stale next hop.</summary>
    [Test]
    public async Task TermChangesLeaveTheEarlierSnapshotAlone()
    {
        var state = Create();
        var hint = new ReferenceLeaderHint(state.ClusterId, Id(1), 1, 4, state.Membership!.FindNode("alpha")!);
        var original = ReferenceLeaderDirectory.Create(state).Observe(hint);
        var next = original.ObserveTerm(Id(1), 5).Observe(hint);
        _ = await Assert.That(next.TryGet(Id(1), out _)).IsFalse();
        _ = await Assert.That(original.TryGet(Id(1), out var retained)).IsTrue();
        _ = await Assert.That(retained).IsEqualTo(hint);
        var elected = hint with { Node = state.Membership.FindNode("bravo")!, Term = 5 };
        next = next.Observe(elected);
        _ = await Assert.That(next.TryGet(Id(1), out var candidate)).IsTrue();
        _ = await Assert.That(candidate).IsEqualTo(elected);
        next = next.Observe(hint with { Term = 5 }).Observe(elected);
        _ = await Assert.That(next.TryGet(Id(1), out _)).IsFalse();
        next = next.Observe(hint with { Term = 6, Node = hint.Node with { Incarnation = Id(80) } }).Observe(hint with { Term = 6, Configuration = 2 })
                   .Observe(hint with { Term = 6, Cluster = Id(80) });
        _ = await Assert.That(next.TryGet(Id(1), out _)).IsFalse();
        _ = await Assert.That(next.Observe(hint with { Term = 6 }).TryGet(Id(1), out _)).IsTrue();
        _ = await Assert.That(next.TryGet(Id(99), out _)).IsFalse();
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Id(70), [Node("alpha"), Node("bravo"), Node("charlie")])
        {
            DataMembers = [Node("delta")],
        };
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var pending = Placement(8, 8) with { Proof = null, ReadyRevision = 0 };
        return new CatalogCheckpoint(manifest.ClusterId, 8, membership)
        {
            Groups = new CatalogGroupDirectory([Placement(1, 2), Placement(2, 4), Placement(3, 6), pending], membership, 8),
        };
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name) => new(
        name,
        Guid.NewGuid(),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogGroupPlacement Placement(int group, ulong revision) => new(
        new CatalogGroupPlan(Id(group + 10), Id(group), "alpha", ["alpha", "bravo", "charlie"]),
        revision,
        new CatalogGroupProof(Id(group), Id(group + 10), 2, 2, 1),
        revision + 1);
}
