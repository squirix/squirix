using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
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
