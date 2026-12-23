using System;
using System.Collections.Immutable;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Cluster.Dynamic.RangeExpansionProgress;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Expansion must resume at the same child after every split and publication.</summary>
public sealed class RangeExpansionProgressTests
{
    private static readonly Guid Target = Id(2);

    /// <summary>Reconstructs the exact command input without an in-memory cursor.</summary>
    /// <param name="count">Number of founding groups.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task ResumesEveryPublishedStep(int count)
    {
        var state = Initial(count);
        var original = state.Ranges!.Routes;
        _ = await Assert.That(RangeExpansionPlan.TryCreate(original.AsSpan(), Target, out var plan)).IsTrue();
        for (var i = 0; i < count; i++)
        {
            _ = await Assert.That(Resolve(state, Target, out var move, out var empty)).IsEqualTo(Step.Split);
            _ = await Assert.That(move).IsEqualTo(plan[i]);
            _ = await Assert.That(empty).IsEqualTo(default(RangeRoute));

            var left = move.Parent with { Id = Id(100 + i), End = move.Cut, Epoch = 2 };
            var right = move.Parent with { Id = Id(200 + i), Start = move.Cut, Epoch = 2 };
            state = Publish(state, 2 * i, [left, right]);
            _ = await Assert.That(Resolve(state, Target, out var next, out var actual)).IsEqualTo(Step.Transfer);
            _ = await Assert.That(next).IsEqualTo(move);
            _ = await Assert.That(actual).IsEqualTo(right);
            var before = state.Ranges!.Routes;
            var selected = (2 * i) + 1;
            state = Publish(state, selected, [right with { Id = Id(300 + i), Epoch = 3, Owner = Target }]);
            var after = state.Ranges!.Routes;
            _ = await Assert.That(after.Length).IsEqualTo(before.Length);
            for (var j = 0; j < before.Length; j++)
            {
                if (j != selected)
                    _ = await Assert.That(after[j]).IsEqualTo(before[j]);
            }

            _ = await Assert.That(Resolve(state, Target, out var following, out _)).IsNotEqualTo(Step.Transfer);
            _ = await Assert.That(following.Parent.Id).IsNotEqualTo(move.Parent.Id);
        }

        _ = await Assert.That(Resolve(state, Target, out var done, out var child)).IsEqualTo(Step.Done);
        _ = await Assert.That(done).IsEqualTo(default(RangeExpansionPlan.Move));
        _ = await Assert.That(child).IsEqualTo(default(RangeRoute));
    }

    /// <summary>Rejects inconsistent maps even if the first untouched founder appears ready for a split.</summary>
    [Test]
    public async Task RejectsOutOfOrderOrForgedOwnership()
    {
        var initial = Initial(3);
        var map = initial.Ranges!;
        _ = await Assert.That(RangeExpansionPlan.TryCreate(map.Routes.AsSpan(), Target, out var plan)).IsTrue();
        await InvalidAsync(initial, plan[0].Parent.Owner);
        await InvalidAsync(initial, Guid.Empty);
        await InvalidAsync(initial with { Ranges = null }, Target);
        await InvalidAsync(initial with { Ranges = map with { Routes = map.Routes.RemoveAt(2) } }, Target);
        await InvalidAsync(initial with { Ranges = map with { Routes = map.Routes.SetItem(2, plan[2].Parent with { Id = Id(55) }) } }, Target);
        var late = plan[1];
        await InvalidAsync(
            Publish(initial, 1, [
                late.Parent with { Id = Id(33), End = late.Cut, Epoch = 2 },
                late.Parent with { Id = Id(34), Start = late.Cut, Epoch = 2 },
            ]),
            Target);

        var first = plan[0];
        var left = first.Parent with { Id = Id(41), End = first.Cut, Epoch = 2 };
        var right = first.Parent with { Id = Id(42), Start = first.Cut, Epoch = 2 };
        await InvalidAsync(Publish(initial, 0, [left with { End = first.Cut - 1 }, right with { Start = first.Cut - 1 }]), Target);
        await InvalidAsync(Publish(initial, 0, [left, right with { Id = left.Id }]), Target);
        await InvalidAsync(Publish(initial, 0, [left, right with { Epoch = 3 }]), Target);
        var split = Publish(initial, 0, [left, right]);
        await InvalidAsync(split with { Ranges = split.Ranges! with { Routes = split.Ranges.Routes.SetItem(1, right with { Id = Id(99) }) } }, Target);
        await InvalidAsync(Publish(split, 1, [right with { Id = first.Parent.Id, Owner = Target, Epoch = 3 }]), Target);
        await InvalidAsync(Publish(split, 1, [right with { Id = Id(43), Owner = Id(4), Epoch = 3 }]), Target);
        await InvalidAsync(Publish(split, 1, [right with { Id = Id(43), Owner = Target, Epoch = 2 }]), Target);
    }

    private static async Task InvalidAsync(CatalogCheckpoint state, Guid target)
    {
        _ = await Assert.That(Resolve(state, target, out var move, out var right)).IsEqualTo(Step.Invalid);
        _ = await Assert.That(move).IsEqualTo(default(RangeExpansionPlan.Move));
        _ = await Assert.That(right).IsEqualTo(default(RangeRoute));
    }

    private static CatalogCheckpoint Initial(int count)
    {
        var cluster = Id(1);
        var routes = ImmutableArray.CreateBuilder<RangeRoute>(count);
        for (var i = 0; i < count; i++)
            routes.Add(RangeInitialPlacement.Route(RangeGroupAllocation.InitialRangeId(cluster, i), RangeGroupAllocation.InitialGroupId(cluster, i), i, count));

        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], [])
        {
            NamespaceQuota = new RangeNamespaceQuota(0, count),
        };
        return new CatalogCheckpoint(cluster, 10, null) { Ranges = new RangeCatalogState(10, routes.MoveToImmutable(), metadata) };
    }

    private static CatalogCheckpoint Publish(CatalogCheckpoint state, int index, ImmutableArray<RangeRoute> children)
    {
        var map = state.Ranges!;
        var parent = map.Routes[index];
        var revision = state.Revision + 3;
        var change = new RangeChange(Id(800 + index), Id(900 + index), 1, 1, [parent], children);
        var metadata = map.Metadata with
        {
            Retired = map.Metadata.Retired.Add(parent.Id),
            Decisions = map.Metadata.Decisions.Add(new RangeDecision(change, revision - 2, Decision: revision - 1, Published: revision)),
        };
        var routes = map.Routes.RemoveAt(index).InsertRange(index, children);
        return state with { Revision = revision, Ranges = new RangeCatalogState(revision, routes, metadata) };
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);
}
