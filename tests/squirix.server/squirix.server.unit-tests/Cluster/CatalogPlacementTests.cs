using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Checks deterministic equal-weight placement and bounds on simultaneous slot moves.</summary>
public sealed class CatalogPlacementTests
{
    private static readonly Guid A = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid B = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid C = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid D = new(4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    /// <summary>Adding a fourth group moves exactly its assigned share and preserves the other slots.</summary>
    [Test]
    public async Task FourthGroupReceivesExactly4096Slots()
    {
        var original = ThreeGroups();
        var moves = original.PlanMoves([D, C, B, A], [], 16_384);
        var again = original.PlanMoves([A, B, C, D], [], 16_384);

        _ = await Assert.That(moves.Length).IsEqualTo(4096);
        _ = await Assert.That(again.AsSpan().SequenceEqual(moves.AsSpan())).IsTrue();
        _ = await Assert.That(moves[0]).IsEqualTo(new CatalogSlotMove(0, A, 5, D));
        _ = await Assert.That(moves[1366]).IsEqualTo(new CatalogSlotMove(5462, B, 5, D));
        _ = await Assert.That(moves[2731]).IsEqualTo(new CatalogSlotMove(10923, C, 5, D));

        var counts = new int[3];
        foreach (var move in moves)
        {
            if (move.Source == A)
                counts[0]++;
            else if (move.Source == B)
                counts[1]++;
            else
                counts[2]++;
        }

        _ = await Assert.That((counts[0], counts[1], counts[2])).IsEqualTo((1366, 1365, 1365));
    }

    /// <summary>Pending moves consume the target allocation and their slots cannot be proposed again.</summary>
    [Test]
    public async Task SubsequentBatchSkipsClaimedSlots()
    {
        var original = ThreeGroups();
        var pending = original.PlanMoves([A, B, C, D], [], 4094);
        var next = original.PlanMoves([A, B, C, D], pending.AsSpan(), 6);

        _ = await Assert.That(pending.Length).IsEqualTo(4094);
        _ = await Assert.That(next.Length).IsEqualTo(2);
        _ = await Assert.That(next[0]).IsEqualTo(new CatalogSlotMove(12286, C, 5, D));
        _ = await Assert.That(next[1]).IsEqualTo(new CatalogSlotMove(12287, C, 5, D));
    }

    /// <summary>Replanning a stable distribution creates no new work.</summary>
    [Test]
    public async Task BalancedMapDoesNotChurn()
    {
        ImmutableArray<CatalogSlotRange> ranges =
        [
            new CatalogSlotRange(0, 4096, A, 1),
            new CatalogSlotRange(4096, 8192, B, 3),
            new CatalogSlotRange(8192, 12288, C, 7),
            new CatalogSlotRange(12288, 16384, D, 11),
        ];
        var map = new CatalogSlotMap(25, ranges);

        _ = await Assert.That(map.PlanMoves([B, C, A, D], [], 4096)).IsEmpty();
    }

    /// <summary>Claims based on stale epochs cannot influence a new placement plan.</summary>
    [Test]
    public void RefusesPendingForStaleEpoch()
    {
        var map = ThreeGroups();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(map, static input =>
            _ = input.PlanMoves([A, B, C, D], [new CatalogSlotMove(0, A, 4, D)], 10));
    }

    private static CatalogSlotMap ThreeGroups()
    {
        ImmutableArray<CatalogSlotRange> ranges =
        [
            new CatalogSlotRange(0, 5462, A, 5),
            new CatalogSlotRange(5462, 10923, B, 5),
            new CatalogSlotRange(10923, 16384, C, 5),
        ];
        return new CatalogSlotMap(12, ranges);
    }
}
