using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises range checkpoint framing independently of slot preview recovery.</summary>
public sealed class RangeCatalogCheckpointTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);

    /// <summary>Restores both generations with routing, ownership and capacity proofs intact.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RestoresRangeStateAndRejectsCrossFormat(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range");
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var checkpoint = Create();
        await store.WriteAsync(checkpoint, token);
        await store.WriteAsync(checkpoint with { Revision = 14 }, token);
        var restored = await new CatalogCheckpointStore(directory, rangeFormat: true).ReadAsync(token);
        _ = await Assert.That(restored!.Revision).IsEqualTo(14UL);
        _ = await Assert.That(restored.Ranges!.Routes[1]).IsEqualTo(checkpoint.Ranges!.Routes[1]);
        _ = await Assert.That(restored.Ranges.Metadata.Overlays[0]).IsEqualTo(checkpoint.Ranges.Metadata.Overlays[0]);
        _ = await Assert.That(restored.Ranges.Metadata.Capacity[0].Reservations[0].Amount).IsEqualTo(1L);
        _ = await Assert.That(restored.Ranges.Metadata.Retired[0]).IsEqualTo(Id(9));
        _ = await Assert.That(restored.Ranges.Metadata.Policy).IsEqualTo(checkpoint.Ranges.Metadata.Policy);
        var bytes = CatalogCheckpointStore.Pack(checkpoint);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static item => CatalogCheckpointStore.Decode(item));
        var preview = CatalogCheckpointStore.Pack(checkpoint with { Ranges = null });
        Reject(preview);
    }

    /// <summary>Rejects truncated records and malformed fields even after checksum recomputation.</summary>
    [Test]
    public void RefusesInvalidBoundaries()
    {
        var bytes = CatalogCheckpointStore.Pack(Create());
        Reject(bytes[..^1]);
        const int routes = 50 + 10;
        foreach (var offset in new[] { 4, 38, 50, 54, 55, routes + 40, routes + 50, routes + 58 + 49 })
        {
            var damaged = bytes[..];
            damaged[offset] ^= 0x40;
            BinaryPrimitives.WriteUInt32LittleEndian(damaged.AsSpan(damaged.Length - 4), Crc32C.Compute(damaged.AsSpan(0, damaged.Length - 4)));
            Reject(damaged);
        }
    }

    /// <summary>Rejects retired reuse, duplicate authority, lost activation and double credit.</summary>
    [Test]
    public void RefusesConflictingProofs()
    {
        var checkpoint = Create();
        var state = checkpoint.Ranges!;
        var metadata = state.Metadata;
        var overlay = metadata.Overlays[0];
        RejectState(checkpoint, metadata with { Decisions = [] });
        RejectState(checkpoint, metadata with { Retired = [overlay.Parent] });
        RejectState(checkpoint, metadata with { Overlays = [overlay, overlay with { Attempt = Id(99), Target = Source }] });
        RejectState(checkpoint, metadata with { Capacity = [metadata.Capacity[0] with { Limit = 2 }] });
        RejectState(checkpoint, metadata with { Policy = metadata.Policy with { Version = 2 } });
        var lost = checkpoint with { Revision = 14, Ranges = state with { Metadata = metadata with { Overlays = [] } } };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((checkpoint, lost), static pair => pair.checkpoint.ValidateSuccessor(pair.lost));
    }

    /// <summary>A new identifier cannot erase a published prefix by returning ownership to its source.</summary>
    [Test]
    public void RetiredParentStillRequiresTargetCoverage()
    {
        var checkpoint = Create();
        var state = checkpoint.Ranges!;
        var replacement = state.Routes[0] with { Id = Id(80), Epoch = 2 };
        var retired = state with
        {
            Revision = 14,
            Routes = [replacement, state.Routes[1]],
            Metadata = state.Metadata with { Retired = [Id(9), Id(4)], Overlays = [] },
        };
        RejectUnprovenRetirement(retired);
        var published = retired with { Routes = [replacement with { Owner = Target }, state.Routes[1]] };
        RejectUnprovenRetirement(published);
        var change = new RangeChange(Id(10), Id(81), 1, 1, [state.Routes[0]], [published.Routes[0]])
        {
            After = state.Metadata.Decisions[0].Change.Through,
        };
        var proof = new RangeDecision(
            change,
            14,
            new HandoffLogPosition(7, 2),
            new HandoffLogPosition(8, 2),
            new string('b', 64),
            15,
            Applied: new HandoffLogPosition(9, 2),
            Published: 16,
            DecisionTerm: 2,
            PublicationTerm: 2);
        var proven = published with { Revision = 16, Metadata = published.Metadata with { Decisions = state.Metadata.Decisions.Add(proof) } };
        var after = checkpoint with { Revision = 16, Ranges = proven };
        after.Validate();
        checkpoint.ValidateSuccessor(after);
        return;

        void RejectUnprovenRetirement(RangeCatalogState candidate)
        {
            var invalid = checkpoint with { Revision = 14, Ranges = candidate };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static next => next.Validate());
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((checkpoint, invalid), static pair => pair.checkpoint.ValidateSuccessor(pair.invalid));
        }
    }

    /// <summary>Conserved totals alone cannot authorize reservation loss or misdirect a terminal credit.</summary>
    [Test]
    public void RequiresExactReservationAndRecipient()
    {
        var checkpoint = Create();
        var state = checkpoint.Ranges!;
        var capacity = state.Metadata.Capacity[0];
        var operation = capacity.Reservations[0];
        var terminal = new RangeCatalogTerminal(operation, false, 8, 14);
        var lost = capacity with { Reservations = [], Grants = [new RangeCatalogGrant(Source, 2, 1), capacity.Grants[1]] };
        RejectSuccessor(checkpoint, state with { Metadata = state.Metadata with { Capacity = [] } });
        RejectSuccessor(checkpoint, WithCapacity(lost));
        RejectSuccessor(checkpoint, WithCapacity(lost with { Terminals = [terminal] }));
        var credit = lost with { Grants = [capacity.Grants[0], new RangeCatalogGrant(Target, 1, 0)], Terminals = [terminal] };
        RejectSuccessor(checkpoint, WithCapacity(credit with { Terminals = [terminal with { Reservation = operation with { DebitIndex = 5 } }] }));
        var next = checkpoint with { Revision = 14, Ranges = WithCapacity(credit) };
        checkpoint.ValidateSuccessor(CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next)));
        var refund = lost with { Terminals = [terminal with { Refunded = true }] };
        checkpoint.ValidateSuccessor(checkpoint with { Revision = 14, Ranges = WithCapacity(refund) });
        return;

        RangeCatalogState WithCapacity(RangeCatalogCapacity scope)
        {
            return state with { Metadata = state.Metadata with { Capacity = [scope] } };
        }
    }

    private static void RejectSuccessor(CatalogCheckpoint before, RangeCatalogState state)
    {
        var after = before with { Revision = 14, Ranges = state };
        after.Validate();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((before, after), static pair => pair.before.ValidateSuccessor(pair.after));
    }

    private static void RejectState(CatalogCheckpoint checkpoint, RangeCatalogMetadata metadata) =>
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(checkpoint with { Ranges = checkpoint.Ranges! with { Metadata = metadata } }, static state => state.Validate());

    private static void Reject(byte[] bytes) =>
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static image => CatalogCheckpointStore.DecodeRange(image));

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Cluster, [Node("alpha"), Node("bravo"), Node("charlie")]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var groups = new CatalogGroupDirectory([Placement(Source, Id(6), 2), Placement(Target, Id(7), 4)], membership, 13);
        const ulong mid = 1UL << 63;
        var parent = new RangeRoute(Id(4), 0, mid, Source, 1);
        var change = new RangeChange(Id(10), Id(11), 1, 1, [parent], [parent with { Id = Id(75), Owner = Target, Epoch = 2 }])
        {
            Through = HandoffBoundary.FromKey("default", "abc"u8),
        };
        var metadata = new RangeCatalogMetadata(
            new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1),
            [Id(9)],
            [new RangeCatalogOverlay(Id(4), 1, Source, Target, Id(10), Id(11), 1, 1, 10, 4, 5, 6, new string('a', 64), "default", "abc")],
            [
                new RangeCatalogCapacity(
                    "default",
                    3,
                    [new RangeCatalogGrant(Source, 1, 1), new RangeCatalogGrant(Target, 0, 0)],
                    [new RangeCatalogReservation(Id(12), Source, Target, 4, 1)],
                    []),
            ])
        {
            Decisions =
            [
                new RangeDecision(
                    change,
                    9,
                    new HandoffLogPosition(4, 2),
                    new HandoffLogPosition(5, 2),
                    new string('a', 64),
                    10,
                    Applied: new HandoffLogPosition(6, 2),
                    Published: 11,
                    Cleanup: new HandoffLogPosition(6, 2),
                    Released: 12,
                    DecisionTerm: 2,
                    PublicationTerm: 2),
            ],
        };
        return new CatalogCheckpoint(Cluster, 13, membership)
        {
            Groups = groups,
            Ranges = new RangeCatalogState(
                8,
                [new RangeRoute(Id(4), 0, mid, Source, 1), new RangeRoute(Id(5), mid, RangeBoundaryCodec.EndOfSpace, Target, 1)],
                metadata),
        };
    }

    private static CatalogGroupPlacement Placement(Guid group, Guid operation, ulong revision) =>
        new(
            new CatalogGroupPlan(operation, group, "alpha", ["alpha", "bravo", "charlie"]),
            revision,
            new CatalogGroupProof(group, operation, 2, 2, 1),
            revision + 1);

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
}
