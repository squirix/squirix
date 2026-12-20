using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Replays the catalog across coordinator changes between each pair of decisions.</summary>
public sealed class RangeDecisionLedgerTests
{
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeRoute Left = new(Id(5), 0, 1UL << 63, Source, 2);
    private static readonly RangeRoute Right = new(Id(6), 1UL << 63, RangeBoundaryCodec.EndOfSpace, Source, 2);
    private static readonly RangeChange Split = new(Id(10), Id(11), 1, 1, [Parent], [Left, Right]);
    private static readonly RangeChange Transfer = new(Id(12), Id(13), 1, 1, [Parent], [Parent with { Id = Id(7), Owner = Target, Epoch = 2 }]);

    /// <summary>A decision alone cannot publish an owner or erase another attempt's fence.</summary>
    [Test]
    public async Task TransferWaitsForActivationAndRetainsTerminalEvidence()
    {
        var before = Create();
        var reserved = Apply(before, new(RangeCatalogAction.Reserve, 13, Transfer));
        Reject(reserved, new(RangeCatalogAction.Reserve, 13, Split));
        Reject(reserved, new(RangeCatalogAction.Reserve, 14, Split));
        Reject(reserved, new(RangeCatalogAction.Abort, 14, Split));
        Reject(reserved, Commit(14, Transfer with { Attempt = Id(40) }));
        Reject(reserved, Commit(14, Transfer) with { Barrier = new(1, 1) });
        Reject(reserved, Commit(14, Transfer) with { Ready = new(2, 2) });
        var decided = Apply(reserved, Commit(14, Transfer));
        _ = await Assert.That(decided.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(decided.Ranges.Metadata.Decisions[0].Decision).IsEqualTo(15UL);
        Reject(decided, new(RangeCatalogAction.Abort, 15, Transfer));
        Reject(decided, new(RangeCatalogAction.Release, 15, Transfer, Decision: 15, Cleanup: new(102, 4)));
        Reject(decided, new(RangeCatalogAction.Publish, 15, Transfer, Decision: 14, Applied: new(82, 5)));
        Reject(decided, new(RangeCatalogAction.Publish, 15, Transfer, Decision: 15, Applied: new(80, 5)));
        var published = Apply(decided, new(RangeCatalogAction.Publish, 15, Transfer, Decision: 15, Applied: new(82, 5)));
        _ = await Assert.That(published.Ranges!.Routes[0]).IsEqualTo(Transfer.Successors[0]);
        _ = await Assert.That(RangeDecisionLedger.Uses(published, Source)).IsTrue();
        var released = Apply(published, new(RangeCatalogAction.Release, 16, Transfer, Decision: 15, Cleanup: new(102, 4)));
        _ = await Assert.That(RangeDecisionLedger.Uses(released, Source)).IsFalse();
        _ = await Assert.That(released.Ranges!.Metadata.Decisions[0].Released).IsEqualTo(17UL);
        Reject(released, new(RangeCatalogAction.Abort, 17, Transfer));
        Reject(released, new(RangeCatalogAction.Reserve, 17, Transfer));
        _ = await Assert.That(before.Ranges!.Routes[0]).IsEqualTo(Parent);
    }

    /// <summary>Abort remains exclusive until the participant acknowledges cleanup.</summary>
    [Test]
    public async Task AbortPreventsDelayedCommitAndAttemptReuse()
    {
        var reserved = Apply(Create(), new(RangeCatalogAction.Reserve, 13, Transfer));
        var aborted = Apply(reserved, new(RangeCatalogAction.Abort, 14, Transfer));
        _ = await Assert.That(aborted.Ranges!.Metadata.Decisions[0].Aborted).IsTrue();
        Reject(aborted, Commit(15, Transfer));
        Reject(aborted, new(RangeCatalogAction.Reserve, 15, Split));
        var released = Apply(aborted, new(RangeCatalogAction.Release, 15, Transfer, Decision: 15, Cleanup: new(102, 4)));
        Reject(released, new(RangeCatalogAction.Reserve, 16, Transfer));
        Reject(released, new(RangeCatalogAction.Reserve, 16, Split with { Attempt = Transfer.Attempt }));
        var fresh = Apply(released, new(RangeCatalogAction.Reserve, 16, Split));
        _ = await Assert.That(fresh.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(fresh.Ranges.Metadata.Decisions.Length).IsEqualTo(2);
    }

    /// <summary>A split and subsequent merge replace whole parent sets and never reuse retired identities.</summary>
    [Test]
    public async Task GeometryPublishesAtomicallyAcrossRecovery()
    {
        var opened = Apply(Create(), new(RangeCatalogAction.Reserve, 13, Split));
        var fence = new RangeGeometryRecord(Id(1), Split, 14, RangeGeometryStep.Fence, new(100, 4), new(100, 4));
        Reject(opened, Commit(14, Split));
        Reject(opened, Commit(14, Split) with { Digest = (fence with { Reservation = 13 }).FenceDigest() });
        var fenced = Apply(opened, Commit(14, Split) with { Digest = fence.FenceDigest() });
        _ = await Assert.That(fenced.Ranges!.Routes.Length).IsEqualTo(1);
        var split = Apply(fenced, new(RangeCatalogAction.Publish, 15, Split, Decision: 15, Applied: new(102, 4)));
        _ = await Assert.That(split.Ranges!.Routes.AsSpan().SequenceEqual(Split.Successors.AsSpan())).IsTrue();
        var released = Apply(split, new(RangeCatalogAction.Release, 16, Split, Decision: 15, Cleanup: new(103, 4)));
        var successor = Parent with { Id = Id(18), Epoch = 3 };
        var merge = new RangeChange(Id(16), Id(17), 1, 1, [Left, Right], [successor]);
        Reject(released, new(RangeCatalogAction.Reserve, 17, merge with { Successors = [successor with { Id = Parent.Id }] }));
        var merging = Apply(released, new(RangeCatalogAction.Reserve, 17, merge));
        Reject(merging, Commit(18, merge));
        var mergedFence = new RangeGeometryRecord(Id(1), merge, 18, RangeGeometryStep.Fence, new(104, 4), new(104, 4));
        Reject(merging, Commit(18, merge) with { Barrier = mergedFence.Position, Digest = fence.FenceDigest() });
        var committed = Apply(merging, Commit(18, merge) with { Barrier = mergedFence.Position, Digest = mergedFence.FenceDigest() });
        _ = await Assert.That(committed.Ranges!.Routes.Length).IsEqualTo(2);
        var merged = Apply(committed, new(RangeCatalogAction.Publish, 19, merge, Decision: 19, Applied: new(105, 4)));
        _ = await Assert.That(merged.Ranges!.Routes.Length).IsEqualTo(1);
        _ = await Assert.That(merged.Ranges.Routes[0]).IsEqualTo(successor);
        _ = await Assert.That(merged.Ranges.Metadata.Retired.Length).IsEqualTo(3);
    }

    private static RangeCatalogCommand Commit(ulong revision, RangeChange change) =>
        new(RangeCatalogAction.Commit, revision, change, new HandoffLogPosition(100, 4),
            change.IsTransfer ? new HandoffLogPosition(80, 5) : null, new string('a', 64));

    /// <summary>A prefix moves only once and keeps both voter sets pinned through final cleanup.</summary>
    [Test]
    public async Task PrefixSurvivesEveryCatalogRestart()
    {
        var cursor = HandoffBoundary.FromKey("cache", "abc"u8);
        var first = Transfer with { Through = cursor };
        var held = Apply(Create(), new(RangeCatalogAction.Reserve, 13, first));
        var committed = Apply(held, Commit(14, first));
        var active = Apply(committed, new(RangeCatalogAction.Publish, 15, first, Decision: 15, Applied: new(82, 5)));
        _ = await Assert.That(active.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(active.Ranges.Metadata.Overlays[0].Key).IsEqualTo("abc");
        var next = Transfer with { Attempt = Id(80), After = cursor, Successors = [Transfer.Successors[0] with { Id = Id(81) }] };
        Reject(active, new(RangeCatalogAction.Reserve, 16, next));
        var released = Apply(active, new(RangeCatalogAction.Release, 16, first, Decision: 15, Cleanup: new(102, 4)));
        _ = await Assert.That(RangeDecisionLedger.Uses(released, Source)).IsTrue();
        Reject(released, new(RangeCatalogAction.Reserve, 17, Split));
        Reject(released, new(RangeCatalogAction.Reserve, 17, next with { After = null }));
        Reject(released, new(RangeCatalogAction.Reserve, 17, next with { Through = cursor }));
        var final = Apply(released, new(RangeCatalogAction.Reserve, 17, next));
        Reject(final, Commit(18, next) with { Barrier = new(101, 4), Ready = new(83, 6) });
        Reject(final, Commit(18, next) with { Barrier = new(103, 5), Ready = new(81, 5) });
        var decided = Apply(final, Commit(18, next) with { Barrier = new(103, 5), Ready = new(83, 6) });
        var published = Apply(decided, new(RangeCatalogAction.Publish, 19, next, Decision: 19, Applied: new(84, 6)));
        _ = await Assert.That(published.Ranges!.Metadata.Overlays.IsEmpty).IsTrue();
        _ = await Assert.That(published.Ranges.Routes[0]).IsEqualTo(next.Successors[0]);
        var done = Apply(published, new(RangeCatalogAction.Release, 20, next, Decision: 19, Cleanup: new(104, 5)));
        _ = await Assert.That(RangeDecisionLedger.Uses(done, Target)).IsFalse();
        var back = new RangeChange(Id(84), Id(85), 1, 1, next.Successors, [Parent with { Id = Id(86), Epoch = 3 }]);
        var returning = Apply(done, new(RangeCatalogAction.Reserve, 21, back));
        var confirmed = Apply(returning, Commit(22, back) with { Barrier = new(85, 6), Ready = new(105, 5) });
        var returned = Apply(confirmed, new(RangeCatalogAction.Publish, 23, back, Decision: 23, Applied: new(106, 5)));
        active.ValidateSuccessor(returned);
    }

    private static CatalogCheckpoint Apply(CatalogCheckpoint before, RangeCatalogCommand command)
    {
        var next = RangeDecisionLedger.Apply(before, command, before.Revision + 1, 3);
        if (next.Revision != before.Revision + 1)
            throw new InvalidDataException($"Catalog did not advance on {command.Action} at {before.Revision}.");

        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        before.ValidateSuccessor(recovered);
        return recovered;
    }

    private static void Reject(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var bytes = CatalogCheckpointStore.Pack(state);
        var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);
        if (!bytes.AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(next)))
            throw new InvalidDataException($"Rejected {command.Action} changed the durable catalog at {state.Revision}.");
    }

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Id(1), [Node("alpha", 31), Node("bravo", 32), Node("charlie", 33)]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var groups = new CatalogGroupDirectory([Placement(Source, Id(8), 2), Placement(Target, Id(9), 4)], membership, 13);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Id(1), 13, null, membership)
        {
            Groups = groups,
            Ranges = new RangeCatalogState(8, [Parent], metadata),
        };
    }

    private static CatalogGroupPlacement Placement(Guid group, Guid operation, ulong revision) =>
        new(new CatalogGroupPlan(operation, group, "alpha", ["alpha", "bravo", "charlie"]), revision,
            new CatalogGroupProof(group, operation, 2, 2, 1), revision + 1);

    private static CatalogNodeIdentity Node(string name, int incarnation) =>
        new(name, Id(incarnation), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);
}
