using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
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
    [Test]
    public async Task RetirementChecksBothSidesOfTheCatalogWrite(CancellationToken token)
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
        var retired = RangeGroupLifecycle.Retire(draining, Proof, 8);
        var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(retired));
        before.ValidateSuccessor(restored);
        _ = await Assert.That(RangeGroupLifecycle.IsRetired(restored, Spare)).IsTrue();
        _ = await Assert.That(RangeGroupLifecycle.IsDraining(restored, Owner)).IsFalse();
        _ = await Assert.That(ReferenceEquals(restored, RangeGroupLifecycle.Retire(restored, Proof, 8))).IsTrue();
        _ = await Assert.That(() => RangeGroupLifecycle.Drain(restored, Spare, 8, 9)).Throws<InvalidDataException>();
        _ = await Assert.That(() => restored.ValidateSuccessor(before with { Revision = 9 })).Throws<InvalidDataException>();
        var ranges = restored.Ranges!;
        var revived = ranges with { Routes = [ranges.Routes[0] with { Owner = Spare }] };
        _ = await Assert.That(() => (restored with { Ranges = revived }).Validate()).Throws<InvalidDataException>();
    }

    /// <summary>A current owner, grant balance or retained proof prevents retirement.</summary>
    [Test]
    public async Task RetireRequiresOneExactZeroReferenceCut()
    {
        var state = Create();
        var owner = RangeGroupLifecycle.Drain(state, Owner, 6, 7);
        _ = await Assert.That(() => RangeGroupLifecycle.Retire(owner, Proof with { Group = Owner }, 8)).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeGroupLifecycle.Drain(state, Spare, 5, 7)).Throws<InvalidDataException>();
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
            _ = await Assert.That(() => RangeGroupLifecycle.Retire(draining, proof, 8)).Throws<InvalidDataException>();

        var ranges = state.Ranges!;
        var capacity = new RangeCatalogCapacity("default", 1, [new RangeCatalogGrant(Spare, 1, 0)], [], []);
        var withGrant = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Capacity = [capacity] } } };
        var blocked = RangeGroupLifecycle.Drain(withGrant, Spare, 6, 7);
        _ = await Assert.That(() => RangeGroupLifecycle.Retire(blocked, Proof, 8)).Throws<InvalidDataException>();
    }

    /// <summary>The source cleanup log is independent of the target's larger activation position and term.</summary>
    [Test]
    public async Task RetirementFollowsLocalCleanupAndExactCatalogCut()
    {
        var moved = Transfer(Create(), Spare, new(100, 4), new(800, 50));
        var draining = RangeGroupLifecycle.Drain(moved, Owner, 10, 11);
        var proof = new RangeGroupLifecycleProof(Cluster, Owner, 11, 1, 103, 4, 0, 0);
        foreach (var invalid in new[]
        {
            proof with { BarrierIndex = 99, BarrierTerm = 9 },
            proof with { BarrierIndex = 102 },
            proof with { BarrierTerm = 3 },
            proof with { Revision = 10 },
        })
            _ = await Assert.That(() => RangeGroupLifecycle.Retire(draining, invalid, 12)).Throws<InvalidDataException>();

        var command = new RangeCatalogCommand(RangeCatalogAction.Retire, 11, Retirement: proof);
        var advanced = draining with { Revision = 12 };
        _ = await Assert.That(ReferenceEquals(advanced, RangeDecisionLedger.Apply(advanced, command, 13, 3))).IsTrue();
        _ = await Assert.That(() => RangeGroupLifecycle.Retire(advanced, proof, 13)).Throws<InvalidDataException>();
        var retired = RangeDecisionLedger.Apply(draining, command, 12, 3);
        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(retired));
        _ = await Assert.That(RangeGroupLifecycle.IsRetired(recovered, Owner)).IsTrue();
        _ = await Assert.That(ReferenceEquals(recovered, RangeDecisionLedger.Apply(recovered, command, 13, 3))).IsTrue();
    }

    /// <summary>Revalidating a tombstone must include earlier target history, even after the range was moved back.</summary>
    [Test]
    public async Task RestoredTombstoneCannotPrecedeAnEarlierActivation()
    {
        var moved = Transfer(Create(), Spare, new(100, 4), new(800, 50));
        var returned = Transfer(moved, Owner, new(805, 51), new(104, 5));
        var draining = RangeGroupLifecycle.Drain(returned, Spare, 14, 15);
        var retired = RangeGroupLifecycle.Retire(draining, new(Cluster, Spare, 15, 1, 808, 51, 0, 0), 16);
        var ranges = retired.Ranges!;
        var first = ranges.Metadata.Decisions[0];
        foreach (var corrupt in new[]
        {
            first with { Applied = new(808, 50) },
            first with { Ready = new(809, 52), Applied = new(810, 52) },
            first with { Ready = new(800, 52), Applied = new(802, 52) },
        })
        {
            var history = ranges.Metadata with { Decisions = ranges.Metadata.Decisions.SetItem(0, corrupt) };
            var snapshot = retired with { Ranges = ranges with { Metadata = history } };
            _ = await Assert.That(() => RangeGroupLifecycle.Validate(snapshot)).Throws<InvalidDataException>();
        }

        // A release after the asserted zero-dependency cut cannot be hidden by a later tombstone.
        var stale = ranges.Metadata.Lifecycle[0];
        var early = stale with { ExpectedRevision = 10, DrainRevision = 11, Proof = stale.Proof!.Value with { Revision = 12 } };
        var changed = ranges.Metadata with { Lifecycle = [early] };
        _ = await Assert.That(() => RangeGroupLifecycle.Validate(retired with { Ranges = ranges with { Metadata = changed } }))
            .Throws<InvalidDataException>();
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
        var capacity = new RangeCatalogCapacity("cache", 1, [new(Owner, 1, 0)], [], [terminal]);
        var recorded = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Capacity = [capacity] } } };
        var draining = RangeGroupLifecycle.Drain(recorded, Spare, 6, 7);
        var at = Proof with { BarrierIndex = (ulong)last };
        _ = await Assert.That(() => RangeGroupLifecycle.Retire(draining, at, 8)).Throws<InvalidDataException>();
        var retired = RangeGroupLifecycle.Retire(draining, at with { BarrierIndex = (ulong)last + 1 }, 8);
        _ = await Assert.That(RangeGroupLifecycle.IsRetired(retired, Spare)).IsTrue();
    }

    private static CatalogCheckpoint Transfer(CatalogCheckpoint state, Guid destination, HandoffLogPosition source, HandoffLogPosition target)
    {
        var parent = state.Ranges!.Routes[0];
        var child = parent with { Id = Guid.NewGuid(), Owner = destination, Epoch = parent.Epoch + 1 };
        var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [parent], [child]);
        ulong start = state.Revision;
        var held = RangeDecisionLedger.Apply(state, new(RangeCatalogAction.Reserve, start, change), start + 1, 3);
        var decided = RangeDecisionLedger.Apply(held, new(RangeCatalogAction.Commit, start + 1, change, source, target,
            new string('a', 64)), start + 2, 3);
        var published = RangeDecisionLedger.Apply(decided, new(RangeCatalogAction.Publish, start + 2, change, Decision: start + 2,
            Applied: target with { Index = target.Index + 2 }), start + 3, 3);
        return RangeDecisionLedger.Apply(published, new(RangeCatalogAction.Release, start + 3, change, Decision: start + 2,
            Cleanup: source with { Index = source.Index + 2 }), start + 4, 3);
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Cluster, [Node("alpha"), Node("bravo"), Node("charlie")]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var directory = new CatalogGroupDirectory([Placement(Owner, 2), Placement(Spare, 4)], membership, 6);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Cluster, 6, null, membership)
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
