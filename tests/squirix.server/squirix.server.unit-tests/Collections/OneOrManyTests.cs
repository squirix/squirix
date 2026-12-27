using System;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Collections;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Collections;

/// <summary>Checks inline and borrowed elements through the same value-type cursor.</summary>
[Immutable]
public sealed class OneOrManyTests : ServerUnitTestBase
{
    /// <summary>Default, empty, null and zero have distinct cardinalities.</summary>
    [Test]
    public async Task EmptyAndDefaultItemsStayDistinct()
    {
        var empty = default(OneOrMany<int>);
        var none = new OneOrMany<int>([]);
        var single = new OneOrMany<int>(0);
        var nullable = new OneOrMany<string?>(item: null);
        _ = await Assert.That(empty.Count).IsEqualTo(0);
        _ = await Assert.That(none.GetEnumerator().MoveNext()).IsFalse();
        _ = await Assert.That(single.Count).IsEqualTo(1);
        _ = await Assert.That(single[0]).IsEqualTo(0);
        _ = await Assert.That(nullable.Count).IsEqualTo(1);
        _ = await Assert.That(nullable[^1]).IsNull();
    }

    /// <summary>Value elements remain ordered and are not boxed by construction or iteration.</summary>
    [Test]
    public async Task IterationDoesNotAllocate()
    {
        int[] values = [2, 3, 4];
        _ = Digits(new OneOrMany<int>(1));
        _ = Digits(new OneOrMany<int>(values));
        var before = GC.GetAllocatedBytesForCurrentThread();
        var single = Digits(new OneOrMany<int>(1));
        var many = Digits(new OneOrMany<int>(values));
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        _ = await Assert.That(single).IsEqualTo(1);
        _ = await Assert.That(many).IsEqualTo(234);
        _ = await Assert.That(allocated).IsEqualTo(0L);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static int Digits(OneOrMany<int> values)
    {
        var result = 0;
        foreach (var value in values)
            result = (10 * result) + value;

        return result;
    }
}
