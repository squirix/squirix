using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the lifetime of an independent data group through durable catalog recovery.</summary>
public sealed class RangeGroupLifecycleTests
{
    private static readonly Guid Cluster = Guid.NewGuid();
    private static readonly Guid Owner = Guid.NewGuid();
    private static readonly Guid Spare = Guid.NewGuid();
    private static readonly RangeGroupLifecycleProof Proof = new(Cluster, Spare, 7, 1, 3, 2, 0, 0);

    /// <summary>A stale reply cannot enqueue a decision and a lost catalog race cannot report success.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RetirementChecksBothSidesOfWrite(CancellationToken token)
    {
        var draining = RangeGroupLifecycle.Drain(Create(), Spare, 6, 7);
        var reply = Proof with { Revision = 6 };
        var calls = 0;
        var peers = new RangeHandoffDriver.Peers(
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _, _) => throw new InvalidOperationException(),
            (command, _) =>
            {
                calls++;
                return Task.FromResult(calls == 1 ? draining : RangeDecisionLedger.Apply(draining, command.Range!, 8, 2));
            },
            static (_, _) => throw new InvalidOperationException())
        {
            RetirementAsync = (_, _, _) => Task.FromResult(reply),
        };

        _ = await Assert.That(await RangeRetirementDriver.AdvanceAsync(draining, Spare, peers, token)).IsFalse();
        reply = Proof with { Pending = 1 };
        _ = await Assert.That(await RangeRetirementDriver.AdvanceAsync(draining, Spare, peers, token)).IsFalse();
        _ = await Assert.That(calls).IsEqualTo(0);
        reply = Proof;
        _ = await Assert.That(await RangeRetirementDriver.AdvanceAsync(draining, Spare, peers, token)).IsFalse();
        _ = await Assert.That(await RangeRetirementDriver.AdvanceAsync(draining, Spare, peers, token)).IsTrue();
        _ = await Assert.That(calls).IsEqualTo(2);
    }

    /// <summary>A group ID stays retired across restart, a repeated decision and a later checkpoint.</summary>
    [Test]
    public async Task TombstoneSurvivesRecovery()
    {
        var before = Create();
        var draining = RangeGroupLifecycle.Drain(before, Spare, 6, 7);
        var retired = RangeGroupLifecycle.Retire(draining, in Proof, 8);
        var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(retired));
        before.ValidateSuccessor(restored);
        _ = await Assert.That(RangeGroupLifecycle.IsRetired(restored, Spare)).IsTrue();
        _ = await Assert.That(RangeGroupLifecycle.IsDraining(restored, Owner)).IsFalse();
        _ = await Assert.That(ReferenceEquals(restored, RangeGroupLifecycle.Retire(restored, in Proof, 8))).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(restored, static item => RangeGroupLifecycle.Drain(item, Spare, 8, 9));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((restored, before), static item => item.restored.ValidateSuccessor(item.before with { Revision = 9 }));
        var ranges = restored.Ranges!;
        var revived = ranges with { Routes = [ranges.Routes[0] with { Owner = Spare }] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((restored, revived), static item => (item.restored with { Ranges = item.revived }).Validate());
    }

    /// <summary>A current owner, grant balance or retained proof prevents retirement.</summary>
    [Test]
    public void RetireRequiresOneExactZeroReferenceCut()
    {
        var state = Create();
        var owner = RangeGroupLifecycle.Drain(state, Owner, 6, 7);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(owner, static item => RangeGroupLifecycle.Retire(item, Proof with { Group = Owner }, 8));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(state, static item => RangeGroupLifecycle.Drain(item, Spare, 5, 7));
        var draining = RangeGroupLifecycle.Drain(state, Spare, 6, 7);
        RangeGroupLifecycleProof[] bad =
        [
            Proof with { Cluster = Guid.NewGuid() },
            Proof with { Configuration = 2 },
            Proof with { BarrierIndex = 2 },
            Proof with { BarrierTerm = 1 },
            Proof with { Pending = 1 },
            Proof with { RetainedProofs = 1 },
            Proof with { Revision = 6 },
        ];
        foreach (var proof in bad)
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((draining, proof), static item => RangeGroupLifecycle.Retire(item.draining, in item.proof, 8));

        var ranges = state.Ranges!;
        var capacity = new RangeCatalogCapacity("default", 1, [new RangeCatalogGrant(Spare, 1, 0)], [], []);
        var withGrant = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Capacity = [capacity] } } };
        var blocked = RangeGroupLifecycle.Drain(withGrant, Spare, 6, 7);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(blocked, static item => RangeGroupLifecycle.Retire(item, in Proof, 8));
    }

    /// <summary>The source cleanup log is independent of the target's larger activation position and term.</summary>
    [Test]
    public async Task RetirementRequiresCleanupAndExactCut()
    {
        var moved = Transfer(Create(), Spare, new HandoffLogPosition(100, 4), new HandoffLogPosition(800, 50));
        var draining = RangeGroupLifecycle.Drain(moved, Owner, 10, 11);
        var proof = new RangeGroupLifecycleProof(Cluster, Owner, 11, 1, 103, 4, 0, 0);
        foreach (var invalid in new[]
        {
            proof with { BarrierIndex = 99, BarrierTerm = 9 },
            proof with { BarrierIndex = 102 },
            proof with { BarrierTerm = 3 },
            proof with { Revision = 10 },
        })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((draining, invalid), static item => RangeGroupLifecycle.Retire(item.draining, in item.invalid, 12));

        var command = new RangeCatalogCommand(RangeCatalogAction.Retire, 11, Retirement: proof);
        var advanced = draining with { Revision = 12 };
        _ = await Assert.That(ReferenceEquals(advanced, RangeDecisionLedger.Apply(advanced, command, 13, 3))).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((advanced, proof), static item => RangeGroupLifecycle.Retire(item.advanced, in item.proof, 13));
        var retired = RangeDecisionLedger.Apply(draining, command, 12, 3);
        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(retired));
        _ = await Assert.That(RangeGroupLifecycle.IsRetired(recovered, Owner)).IsTrue();
        _ = await Assert.That(ReferenceEquals(recovered, RangeDecisionLedger.Apply(recovered, command, 13, 3))).IsTrue();
    }

    /// <summary>Revalidating a tombstone must include earlier target history, even after the range was moved back.</summary>
    [Test]
    public void TombstoneFollowsPriorActivation()
    {
        var moved = Transfer(Create(), Spare, new HandoffLogPosition(100, 4), new HandoffLogPosition(800, 50));
        var returned = Transfer(moved, Owner, new HandoffLogPosition(805, 51), new HandoffLogPosition(104, 5));
        var draining = RangeGroupLifecycle.Drain(returned, Spare, 14, 15);
        var retired = RangeGroupLifecycle.Retire(draining, new RangeGroupLifecycleProof(Cluster, Spare, 15, 1, 808, 51, 0, 0), 16);
        var ranges = retired.Ranges!;
        var first = ranges.Metadata.Decisions[0];
        foreach (var corrupt in new[]
        {
            first with { Applied = new HandoffLogPosition(808, 50) },
            first with { Ready = new HandoffLogPosition(809, 52), Applied = new HandoffLogPosition(810, 52) },
            first with { Ready = new HandoffLogPosition(800, 52), Applied = new HandoffLogPosition(802, 52) },
        })
        {
            var history = ranges.Metadata with { Decisions = ranges.Metadata.Decisions.SetItem(0, corrupt) };
            var snapshot = retired with { Ranges = ranges with { Metadata = history } };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(snapshot, static item => RangeGroupLifecycle.Validate(item));
        }

        // A release after the asserted zero-dependency cut cannot be hidden by a later tombstone.
        var stale = ranges.Metadata.Lifecycle[0];
        var early = stale with { ExpectedRevision = 10, DrainRevision = 11, Proof = stale.Proof!.Value with { Revision = 12 } };
        var changed = ranges.Metadata with { Lifecycle = [early] };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((retired, ranges, changed), static item => RangeGroupLifecycle.Validate(item.retired with { Ranges = item.ranges with { Metadata = item.changed } }));
    }

    /// <summary>Terminal debit and credit indices belong to separate logs. A refund applies on the original donor.</summary>
    /// <param name="donor">Whether the retired group donated the grant.</param>
    /// <param name="refund">Whether the terminal refunded it instead of crediting the target.</param>
    /// <param name="last">The last local grant index.</param>
    [Test]
    [Arguments(true, false, 40)]
    [Arguments(true, true, 80)]
    [Arguments(false, false, 80)]
    [Arguments(false, true, 2)]
    public async Task RetirementFollowsLocalGrantHistory(bool donor, bool refund, int last)
    {
        var state = Create();
        var ranges = state.Ranges!;
        var transfer = new RangeCatalogReservation(Guid.NewGuid(), donor ? Spare : Owner, donor ? Owner : Spare, 40, 1);
        var terminal = new RangeCatalogTerminal(transfer, refund, 80, 6);
        var capacity = new RangeCatalogCapacity("cache", 1, [new RangeCatalogGrant(Owner, 1, 0)], [], [terminal]);
        var recorded = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Capacity = [capacity] } } };
        var draining = RangeGroupLifecycle.Drain(recorded, Spare, 6, 7);
        var at = Proof with { BarrierIndex = ulong.CreateChecked(last) };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((draining, at), static item => RangeGroupLifecycle.Retire(item.draining, in item.at, 8));
        var retired = RangeGroupLifecycle.Retire(draining, at with { BarrierIndex = ulong.CreateChecked(last) + 1 }, 8);
        _ = await Assert.That(RangeGroupLifecycle.IsRetired(retired, Spare)).IsTrue();
    }

    private static CatalogCheckpoint Transfer(CatalogCheckpoint state, Guid destination, HandoffLogPosition source, HandoffLogPosition target)
    {
        var parent = state.Ranges!.Routes[0];
        var child = parent with { Id = Guid.NewGuid(), Owner = destination, Epoch = parent.Epoch + 1 };
        var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [parent], [child]);
        var start = state.Revision;
        var held = RangeDecisionLedger.Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, start, change), start + 1, 3);
        var decided = RangeDecisionLedger.Apply(
            held,
            new RangeCatalogCommand(
                RangeCatalogAction.Commit,
                start + 1,
                change,
                source,
                target,
                new string('a', 64)),
            start + 2,
            3);
        var published = RangeDecisionLedger.Apply(
            decided,
            new RangeCatalogCommand(
                RangeCatalogAction.Publish,
                start + 2,
                change,
                Decision: start + 2,
                Applied: target with { Index = target.Index + 2 }),
            start + 3,
            3);
        return RangeDecisionLedger.Apply(
            published,
            new RangeCatalogCommand(
                RangeCatalogAction.Release,
                start + 3,
                change,
                Decision: start + 2,
                Cleanup: source with { Index = source.Index + 2 }),
            start + 4,
            3);
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Cluster, [Node("alpha"), Node("bravo"), Node("charlie")]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var directory = new CatalogGroupDirectory([Placement(Owner, 2), Placement(Spare, 4)], membership, 6);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Cluster, 6, membership)
        {
            Groups = directory,
            Ranges = new RangeCatalogState(6, [new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Owner, 1)], metadata),
        };
    }

    private static CatalogGroupPlacement Placement(Guid group, ulong revision)
    {
        var plan = new CatalogGroupPlan(Guid.NewGuid(), group, "alpha", ["alpha", "bravo", "charlie"]);
        return new CatalogGroupPlacement(plan, revision, new CatalogGroupProof(group, plan.OperationId, 2, 2, 1), revision + 1);
    }

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
}
