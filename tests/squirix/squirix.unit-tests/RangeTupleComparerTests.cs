using System;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Checks exact cursor order with deliberately colliding hashes.</summary>
[Immutable]
public sealed class RangeTupleComparerTests
{
    /// <summary>Checks all pairwise relations of an independently ordered sequence.</summary>
    [Test]
    public async Task UnsignedHashThenNamespaceThenKey()
    {
        (ulong Hash, byte[] Cache, byte[] Key)[] ordered =
        [
            (0, [0xFF], [0xFF]),
            ((ulong)long.MaxValue, [0xFF], [0xFF]),
            (1UL << 63, "a"u8.ToArray(), "bc"u8.ToArray()),
            (1UL << 63, "ab"u8.ToArray(), "c"u8.ToArray()),
            (1UL << 63, "ab"u8.ToArray(), "cd"u8.ToArray()),
            (1UL << 63, "ab"u8.ToArray(), [0x7F]),
            (1UL << 63, "ab"u8.ToArray(), [0x80]),
            (1UL << 63, [0x7F], [0xFF]),
            (1UL << 63, [0x80], [0x01]),
            (ulong.MaxValue, [0x01], [0x01]),
        ];

        for (var i = 0; i < ordered.Length; i++)
        {
            var left = ordered[i];
            for (var j = 0; j < ordered.Length; j++)
            {
                var right = ordered[j];
                var order = RangeTupleComparer.Compare(left.Hash, left.Cache, left.Key, right.Hash, right.Cache, right.Key);
                _ = await Assert.That(Math.Sign(order)).IsEqualTo(i.CompareTo(j));
            }
        }

        _ = await Assert.That(RangeTupleComparer.Compare(7, "x"u8, "one"u8, 7, [120], [111, 110, 101])).IsEqualTo(0);
    }
}
