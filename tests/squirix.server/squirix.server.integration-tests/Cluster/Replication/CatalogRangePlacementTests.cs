using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercise the complete unsigned hash space with incoming groups at different allocation ranks.</summary>
public sealed class CatalogRangePlacementTests
{
    /// <summary>Adjacent ownership epochs must never become one implicit transfer even for the same group.</summary>
    [Test]
    public async Task EpochBoundaryEndsRange()
    {
        const ulong half = 1UL << 63;
        var left = new RangeRoute(Id(10), 0, half, Id(1), 3);
        var right = new RangeRoute(Id(11), half, RangeBoundaryCodec.EndOfSpace, Id(1), 4);
        _ = await Assert.That(RangeExpansionPlan.TryCreate([left, right], Id(3), out var invalid)).IsFalse();
        _ = await Assert.That(invalid.IsEmpty).IsTrue();
        _ = await Assert.That(RangeExpansionPlan.TryCreate([left, right with { Owner = Id(2) }], Id(3), out var plan)).IsTrue();
        _ = await Assert.That(plan[0].Parent).IsEqualTo(left);
        _ = await Assert.That(plan[1].Parent.Epoch).IsEqualTo(4UL);
        _ = await Assert.That(plan[0].Cut < half && plan[1].Cut > half).IsTrue();
    }

    /// <summary>Each founder gives up one disjoint suffix and only the incoming group's share changes hands.</summary>
    /// <param name="before">The number of founding groups.</param>
    /// <param name="rank">The position of the incoming group.</param>
    [Test]
    [Arguments(3, 0)]
    [Arguments(3, 1)]
    [Arguments(3, 3)]
    [Arguments(5, 0)]
    [Arguments(5, 2)]
    [Arguments(5, 5)]
    public async Task RangePlansBalanceWithoutChurn(int before, int rank)
    {
        var space = (UInt128)ulong.MaxValue + 1;
        var original = new RangeRoute[before];
        for (var i = 0; i < before; i++)
        {
            var start = space * uint.CreateChecked(i) / uint.CreateChecked(before);
            var end = space * uint.CreateChecked(i + 1) / uint.CreateChecked(before);
            original[i] = new RangeRoute(Id(100 + i), ulong.CreateChecked(start), end, Id(2 + (2 * i)), ulong.CreateChecked(1 + i));
        }

        var target = Id(1 + (2 * rank));
        _ = await Assert.That(RangeExpansionPlan.TryCreate(original, target, out var moves)).IsTrue();
        _ = await Assert.That(moves.Length).IsEqualTo(before);
        var final = new RangeRoute[2 * before];
        UInt128 moved = 0;
        UInt128 cursor = 0;
        for (var i = 0; i < before; i++)
        {
            var step = moves[i];
            var parent = original[i];
            _ = await Assert.That(step.Parent).IsEqualTo(parent);
            _ = await Assert.That(step.Target).IsEqualTo(target);
            _ = await Assert.That((UInt128)parent.Start).IsEqualTo(cursor);
            _ = await Assert.That(step.Cut > parent.Start && step.Cut < parent.End).IsTrue();
            var retained = (UInt128)step.Cut - parent.Start;
            _ = await Assert.That(retained).IsEqualTo(Share(i < rank ? i : i + 1));
            moved += parent.End - step.Cut;
            cursor = parent.End;
            final[2 * i] = parent with { Id = Id(200 + i), End = step.Cut, Epoch = parent.Epoch + 1 };
            final[(2 * i) + 1] = parent with { Id = Id(300 + i), Start = step.Cut, Owner = target, Epoch = parent.Epoch + 2 };
        }

        _ = await Assert.That(cursor).IsEqualTo(space);
        _ = await Assert.That(moved).IsEqualTo(Share(rank));
        _ = await Assert.That(RangeExpansionPlan.TryCreate(final, target, out var again)).IsFalse();
        _ = await Assert.That(again.IsEmpty).IsTrue();
        return;

        UInt128 Share(int index)
        {
            var count = uint.CreateChecked(before + 1);
            return (space / count) + (uint.CreateChecked(index) < space % count ? 1U : 0U);
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
