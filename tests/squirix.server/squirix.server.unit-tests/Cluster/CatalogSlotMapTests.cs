using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Exercises catalog coverage and epoch invariants before a serving map can be published.</summary>
public sealed class CatalogSlotMapTests
{
    private static readonly Guid Source = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    /// <summary>A slot move changes only that slot and accepts the replacement as a successor.</summary>
    /// <param name="slot">The slot at an edge or in the middle of the original range.</param>
    [Test]
    [Arguments(0)]
    [Arguments(4080)]
    [Arguments(16383)]
    public async Task MovePreservesUnselectedOwners(int slot)
    {
        var original = new CatalogSlotMap(3, [new CatalogSlotRange(0, 16384, Source, 7)]);
        var moved = original.Move(slot, original.Find(slot), Target, 10);
        original.ValidateSuccessor(moved);

        _ = await Assert.That(moved.Revision).IsEqualTo(10UL);
        _ = await Assert.That(moved.Find(slot)).IsEqualTo(new CatalogSlotRange(slot, slot + 1, Target, 8));
        _ = await Assert.That(moved.Find(slot == 0 ? 1 : 0).Epoch).IsEqualTo(7UL);
        _ = await Assert.That(moved.Find(slot == 0 ? 1 : 0).GroupId).IsEqualTo(Source);
        _ = await Assert.That(original.Find(slot).GroupId).IsEqualTo(Source);
    }

    /// <summary>Adjacent slots moved to the same owner and epoch share one range without absorbing a different epoch.</summary>
    [Test]
    public async Task AdjacentMovesShareOneRange()
    {
        var map = new CatalogSlotMap(
            3,
            [
                new CatalogSlotRange(0, 10, Target, 8),
                new CatalogSlotRange(10, 11, Source, 7),
                new CatalogSlotRange(11, 20, Target, 8),
                new CatalogSlotRange(20, 16384, Target, 9),
            ]);
        var moved = map.Move(10, map.Find(10), Target, 4);
        map.ValidateSuccessor(moved);

        _ = await Assert.That(moved.Ranges.Length).IsEqualTo(2);
        _ = await Assert.That(moved.Find(10)).IsEqualTo(new CatalogSlotRange(0, 20, Target, 8));
        _ = await Assert.That(moved.Find(20)).IsEqualTo(new CatalogSlotRange(20, 16384, Target, 9));
    }

    /// <summary>Rejects overlap and gap in a completed serving map.</summary>
    /// <param name="nextStart">The invalid start of the next range.</param>
    [Test]
    [Arguments(4095)]
    [Arguments(4097)]
    public void RejectsOverlapOrGap(int nextStart) =>
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            nextStart,
            static start => _ = new CatalogSlotMap(3, [new CatalogSlotRange(0, 4096, Source, 1), new CatalogSlotRange(start, 16384, Target, 1)]));

    /// <summary>Rejects a map with trailing unassigned slots.</summary>
    [Test]
    public void RejectsIncompleteServingMap() =>
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            Source, static group => _ = new CatalogSlotMap(3, [new CatalogSlotRange(0, 16383, group, 1)]));

    /// <summary>Rejects proposals based on a stale ownership observation.</summary>
    [Test]
    public void RejectsMoveWithStaleEpoch()
    {
        var map = new CatalogSlotMap(5, [new CatalogSlotRange(0, 16384, Source, 7)]);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            map, static inner => _ = inner.Move(1, new CatalogSlotRange(0, 16384, Source, 6), Target, 6));
    }

    /// <summary>Rejects restored ownership with an older epoch or another owner at the same epoch.</summary>
    /// <param name="epoch">The epoch published for the new owner.</param>
    [Test]
    [Arguments(6UL)]
    [Arguments(7UL)]
    public void RejectsEpochRegression(ulong epoch)
    {
        var old = new CatalogSlotMap(3, [new CatalogSlotRange(0, 8192, Source, 5), new CatalogSlotRange(8192, 16384, Source, 7)]);
        var next = new CatalogSlotMap(4, [new CatalogSlotRange(0, 16384, Target, epoch)]);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((old, next), static maps => maps.old.ValidateSuccessor(maps.next));
    }

    /// <summary>Rejects replay of a map revision even when its ranges are otherwise valid.</summary>
    [Test]
    public void RejectsRevisionReplay()
    {
        var map = new CatalogSlotMap(5, [new CatalogSlotRange(0, 16384, Source, 7)]);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(map, static value => value.ValidateSuccessor(value));
    }
}
