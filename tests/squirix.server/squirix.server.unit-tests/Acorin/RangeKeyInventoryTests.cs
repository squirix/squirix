using System;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks ordered transfer pages independently of physical slot placement.</summary>
public sealed class RangeKeyInventoryTests
{
    /// <summary>Exercises collision order across scalar boundaries and the exclusive end of the hash space.</summary>
    [Test]
    public async Task CollisionOrderUsesNamespaceThenUtf8Key()
    {
        var index = new RangeKeyInventory();
        SlotKey[] ordered =
        [
            new("a", "a"),
            new("a", "aa"),
            new("a", "\uE000"),
            new("a", "\U00010000"),
            new("\uE000", "z"),
            new("\U00010000", "a"),
        ];
        for (var i = ordered.Length - 1; i >= 0; i--)
            index.Add(new RangeKeyInventory.Position(ulong.MaxValue, ordered[i]));

        var page = new SlotKey[ordered.Length + 1];
        _ = await Assert.That(index.CopyRangeKeys(0, ulong.MaxValue, null, page)).IsEqualTo(0);
        _ = await Assert.That(index.CopyRangeKeys(ulong.MaxValue, (UInt128)1 << 64, null, page)).IsEqualTo(ordered.Length);
        for (var i = 0; i < ordered.Length; i++)
            _ = await Assert.That(page[i]).IsEqualTo(ordered[i]);
    }

    /// <summary>Deletion of the cursor and repeated insertion do not skip or duplicate its successor.</summary>
    [Test]
    public async Task ResumesAfterDeletedCursorWithinCollision()
    {
        var index = new SlotStore<int>.KeyInventory();
        var first = new SlotKey("alpha", "a");
        var next = new SlotKey("beta", "a");
        const ulong hash = 0xE6C632B61E964E1FUL;
        index.Add(RangeKeyInventory.Position.For(next));
        index.Add(RangeKeyInventory.Position.For(first));
        index.Add(RangeKeyInventory.Position.For(first));
        var page = new SlotKey[1];
        _ = await Assert.That(index.CopyRangeKeys(2, hash, hash + 1, null, page)).IsEqualTo(1);
        _ = await Assert.That(page[0]).IsEqualTo(first);
        index.Remove(first);
        _ = await Assert.That(index.CopyRangeKeys(1, hash, hash + 1, first, page)).IsEqualTo(1);
        _ = await Assert.That(page[0]).IsEqualTo(next);
        _ = await Assert.That(index.CopyRangeKeys(1, hash, hash + 1, next, page)).IsEqualTo(0);
        index.Remove(next);
        _ = await Assert.That(index.CopyRangeKeys(0, hash, hash + 1, null, page)).IsEqualTo(0);
    }

    /// <summary>Checks invalid bounds even when no data is present.</summary>
    [Test]
    public void InvalidIntervalsCannotAppearEmpty()
    {
        var index = new RangeKeyInventory();
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(index, static input => _ = input.CopyRangeKeys(1, 1, null, []));
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(index, static input => _ = input.CopyRangeKeys(1, 0, null, []));
        _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(index, static input => _ = input.CopyRangeKeys(0, ((UInt128)1 << 64) + 1, null, []));
    }
}
