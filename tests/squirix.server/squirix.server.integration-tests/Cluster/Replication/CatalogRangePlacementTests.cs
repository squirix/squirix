using System;
using System.Collections.Immutable;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises the complete slot-space planner without starting any hosts.</summary>
public sealed class CatalogRangePlacementTests
{
    private const int SlotCount = 16_384;
    private static readonly Guid A = Id(1);
    private static readonly Guid B = Id(2);
    private static readonly Guid C = Id(3);
    private static readonly Guid D = Id(4);

    /// <summary>Minimum moves, stable planned ranges and equal final shares across the full slot space.</summary>
    /// <param name="before">Initial number of data groups.</param>
    /// <param name="limit">The maximum range length.</param>
    /// <exception cref="InvalidOperationException">The planner selected a slot twice.</exception>
    [Test]
    [Arguments(3, 64)]
    [Arguments(3, 128)]
    [Arguments(3, 256)]
    [Arguments(5, 64)]
    [Arguments(5, 128)]
    [Arguments(5, 256)]
    public async Task RangePlansBalanceWithoutChurn(int before, int limit)
    {
        var initial = InitialMap(before);
        var expanded = ImmutableArray.CreateBuilder<Guid>(before + 1);
        for (var group = 1; group <= before + 1; group++)
            expanded.Add(Id(group));

        var groups = expanded.MoveToImmutable();
        var last = groups[^1];
        var changed = new bool[SlotCount];
        var map = initial;
        var count = 0;
        var ranges = 0;
        while (CatalogPlacement.PlanRange(map, groups, limit) is { } move)
        {
            var length = move.Range.End - move.Range.Start;
            _ = await Assert.That(length >= 1 && length <= limit).IsTrue();
            _ = await Assert.That(move.Target).IsEqualTo(last);
            for (var slot = move.Range.Start; slot < move.Range.End; slot++)
            {
                if (changed[slot])
                    throw new InvalidOperationException("The same slot was selected twice.");

                changed[slot] = true;
                var expected = map.Find(slot);
                map = map.Move(slot, in expected, move.Target, map.Revision + 1);
                count++;
            }

            ranges++;
        }

        VerifyFinalMap(initial, map, groups, changed);
        _ = await Assert.That(count).IsEqualTo(SlotCount / (before + 1));
        _ = await Assert.That(ranges).IsLessThan(count);
        _ = await Assert.That(CatalogPlacement.PlanRange(map, groups, limit)).IsNull();
    }

    /// <summary>One range cannot cross an ownership epoch boundary even when the owner remains the same.</summary>
    [Test]
    public async Task EpochBoundaryEndsRange()
    {
        var map = new CatalogSlotMap(11, [new(0, 2, A, 3), new(2, 5462, A, 4), new(5462, 10923, B, 3), new(10923, SlotCount, C, 3)]);
        var plan = CatalogPlacement.PlanRange(map, [D, A, C, B], 64);
        _ = await Assert.That(plan).IsEqualTo(new CatalogRangeMove(new CatalogTransferRange(0, 2), A, D, 3));
        _ = await Assert.That(CatalogPlacement.PlanRange(map, [A, B, C, D], 0)).IsNull();
    }

    /// <summary>A one-slot diagnostic stops at the first committed ownership change.</summary>
    [Test]
    public async Task DiagnosticStopsAfterOneOwnershipChange()
    {
        const int selected = 10;
        var map = InitialMap(3);
        var expected = map.Find(selected);
        var move = CatalogPlacement.PlanAvailableRange(map, [A, B, C, D], [], 64, selected);
        _ = await Assert.That(move).IsEqualTo(new CatalogRangeMove(new CatalogTransferRange(selected, selected + 1), A, D, 1));
        var moved = map.Move(selected, in expected, D, 6);
        _ = await Assert.That(CatalogPlacement.PlanAvailableRange(moved, [A, B, C, D], [], 64, selected)).IsNull();
        var initialNeighbor = map.Find(selected + 1);
        var finalNeighbor = moved.Find(selected + 1);
        _ = await Assert.That((finalNeighbor.GroupId, finalNeighbor.Epoch)).IsEqualTo((initialNeighbor.GroupId, initialNeighbor.Epoch));
    }

    /// <summary>A reservation cannot block a separate source and destination pair.</summary>
    [Test]
    public async Task PlacementUsesIndependentGroupPair()
    {
        var map = InitialMap(3);
        var e = Id(5);
        CatalogTransferClaim pending = new(0, A, D, 1, 6);
        var move = CatalogPlacement.PlanAvailableRange(map, [A, B, C, D, e], [pending], 4, null);
        (Guid? Source, Guid? Target) expected = (B, e);
        _ = await Assert.That((move?.Source, move?.Target)).IsEqualTo(expected);
    }

    /// <summary>Durable attempts of one group leave capacity for an independent pair.</summary>
    [Test]
    public async Task DurableAttemptLimitIsPerGroup()
    {
        var range = new CatalogTransferRange(0, 5);
        var candidate = new CatalogTransferClaim(4, A, D, 1, 6, Range: range);
        var active = ImmutableArray.CreateBuilder<CatalogTransferClaim>(CatalogTransferLedger.MaximumAttemptsPerGroup);
        for (var slot = 0; slot < CatalogTransferLedger.MaximumAttemptsPerGroup; slot++)
            active.Add(candidate with { Slot = slot, Batch = new CatalogTransferBatch(10UL + ulong.CreateChecked(slot), null) });

        var attempts = active.MoveToImmutable();
        _ = await Assert.That(CatalogTransferLedger.CanBegin(attempts, candidate)).IsFalse();
        _ = await Assert.That(CatalogTransferLedger.CanBegin(attempts, new CatalogTransferClaim(5, B, C, 1, 7))).IsTrue();
    }

    private static CatalogSlotMap InitialMap(int count)
    {
        var ranges = ImmutableArray.CreateBuilder<CatalogSlotRange>(count);
        var next = 0;
        for (var group = 0; group < count; group++)
        {
            var end = next + Share(group, count);
            ranges.Add(new CatalogSlotRange(next, end, Id(group + 1), 1));
            next = end;
        }

        return new CatalogSlotMap(5, ranges.MoveToImmutable());
    }

    private static void VerifyFinalMap(CatalogSlotMap initial, CatalogSlotMap map, ImmutableArray<Guid> groups, bool[] changed)
    {
        var counts = new int[groups.Length];
        for (var slot = 0; slot < SlotCount; slot++)
        {
            var was = initial.Find(slot);
            var current = map.Find(slot);
            var group = groups.IndexOf(current.GroupId);
            counts[group]++;
            var exact = changed[slot]
                ? current.Epoch == was.Epoch + 1 && current.GroupId != was.GroupId
                : current.Epoch == was.Epoch && current.GroupId == was.GroupId;
            if (!exact)
                throw new InvalidOperationException("The planner changed the wrong owner or epoch.");
        }

        for (var group = 0; group < groups.Length; group++)
        {
            if (counts[group] != Share(group, groups.Length))
                throw new InvalidOperationException("The planner did not reach equal-weight placement.");
        }
    }

    private static int Share(int group, int groups) => (SlotCount / groups) + (group < (SlotCount % groups) ? 1 : 0);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
