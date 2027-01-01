using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks exact ownership in the complete unsigned hash space, including its exclusive upper bound.</summary>
public sealed class RangeExpansionPlanTests
{
    /// <summary>The destination receives exactly its share, including any ordinal remainder.</summary>
    /// <param name="count">Number of founding groups.</param>
    /// <param name="first">Whether the incoming group sorts before all founders.</param>
    [Test]
    [Arguments(3, false)]
    [Arguments(5, false)]
    [Arguments(5, true)]
    [Arguments(1, true)]
    [Arguments(256, false)]
    public async Task AssignsRemainderByGroupIdentity(int count, bool first)
    {
        var parents = Founders(count);
        var target = Id(first ? 1 : -1);
        _ = await Assert.That(RangeExpansionPlan.TryCreate(parents, target, out var plan)).IsTrue();
        _ = await Assert.That(plan.Length).IsEqualTo(count);
        _ = await Assert.That(RangeExpansionPlan.TryCreate(parents, target, out var repeat)).IsTrue();
        _ = await Assert.That(plan.AsSpan().SequenceEqual(repeat.AsSpan())).IsTrue();

        var space = (UInt128)ulong.MaxValue + 1;
        var share = space / uint.CreateChecked(count + 1);
        var remainder = (int)(space % uint.CreateChecked(count + 1));
        UInt128 moved = 0;
        for (var i = 0; i < count; i++)
        {
            var step = plan[i];
            _ = await Assert.That(step.Parent).IsEqualTo(parents[i]);
            _ = await Assert.That(step.Target).IsEqualTo(target);
            var rank = first ? 1 : 0;
            foreach (var other in parents)
            {
                if (string.CompareOrdinal(other.Owner.ToString("N"), step.Parent.Owner.ToString("N")) < 0)
                    rank++;
            }

            var retained = (UInt128)step.Cut - step.Parent.Start;
            _ = await Assert.That(retained).IsEqualTo(share + (rank < remainder ? 1U : 0U));
            moved += step.Parent.End - step.Cut;
        }

        _ = await Assert.That(moved).IsEqualTo(share + (first && remainder > 0 ? 1U : 0U));
    }

    /// <summary>Never return a partial plan for a malformed, unequal, or already expanded map.</summary>
    [Test]
    public async Task RefusesInvalidExpansion()
    {
        var parents = Founders(3);
        var target = Id(1);
        await RefusedAsync([], target);
        await RefusedAsync(parents, Guid.Empty);
        await RefusedAsync(parents, parents[2].Owner);
        await RefusedAsync(Founders(257), target);
        var (a, b, c) = (parents[0], parents[1], parents[2]);
        await RefusedAsync([a, b, c with { Owner = b.Owner }], target);
        await RefusedAsync([a, b, c with { Owner = Guid.Empty }], target);
        await RefusedAsync([a, b, c with { Id = a.Id }], target);
        await RefusedAsync([a, b, c with { Id = Guid.Empty }], target);
        await RefusedAsync([a, b, c with { Epoch = 0 }], target);
        await RefusedAsync([a, b, c with { Epoch = ulong.MaxValue - 1 }], target);
        await RefusedAsync([a, b, c with { Start = c.Start - 1 }], target);
        await RefusedAsync([a, b, c with { Start = c.Start + 1 }], target);
        await RefusedAsync([a, b, c with { End = ulong.MaxValue }], target);
        await RefusedAsync([a, b, c with { End = c.End + 1 }], target);
        await RefusedAsync([a with { End = a.End - 1 }, b with { Start = b.Start - 1 }, c], target);
    }

    private static RangeRoute[] Founders(int count)
    {
        var routes = new RangeRoute[count];
        for (var i = 0; i < count; i++)
        {
            var start = RangeBoundaryCodec.EndOfSpace * uint.CreateChecked(i) / uint.CreateChecked(count);
            var end = RangeBoundaryCodec.EndOfSpace * uint.CreateChecked(i + 1) / uint.CreateChecked(count);
            routes[i] = new RangeRoute(Id(i + 1000), (ulong)start, end, Id(count - i + 1), 1);
        }

        return routes;
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static async Task RefusedAsync(RangeRoute[] parents, Guid target)
    {
        _ = await Assert.That(RangeExpansionPlan.TryCreate(parents, target, out var plan)).IsFalse();
        _ = await Assert.That(plan.IsEmpty).IsTrue();
    }
}
