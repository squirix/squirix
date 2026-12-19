using System.Text;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Unit tests for <see cref="EntrySizeEstimator{T}" />.</summary>
[Immutable]
public sealed class StoredValueSizeEstimatorTests : ServerUnitTestBase
{
    private const string CacheName = "orders";
    private const string Key = "item";

    /// <summary>JSON is measured from the encoded bytes already owned by the server.</summary>
    [Test]
    public async Task JsonValueWeighsItsBytes()
    {
        var estimator = new EntrySizeEstimator<SlotValue>();
        var key = new SlotKey(CacheName, Key);
        var small = new SlotEntry<SlotValue>(SlotValue.FromJson(Encoding.UTF8.GetBytes("[]")));
        var large = new SlotEntry<SlotValue>(SlotValue.FromJson(Encoding.UTF8.GetBytes("[" + new string('9', 5000) + "]")));

        _ = await Assert.That(estimator.EstimateBytes(key, large, false) - estimator.EstimateBytes(key, small, false)).IsEqualTo(5000L);
        _ = await Assert.That(estimator.MeasureValue(small.Value)).IsEqualTo(2L + JsonUtf8Value.OverheadBytes);
        _ = await Assert.That(estimator.HasUnknownPayloadMagnitude(large, false)).IsFalse();
    }

    /// <summary>Memory usage counts the UTF-8 bytes retained for text.</summary>
    [Test]
    public async Task TextCountsTheRetainedRepresentation()
    {
        var estimator = new EntrySizeEstimator<SlotValue>();
        var key = new SlotKey(CacheName, Key);
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText(new string('x', 4096) + "界😀"));
        var empty = estimator.EstimateBytes(key, new SlotEntry<SlotValue>(default), false);

        _ = await Assert.That(estimator.MeasureValue(entry.Value)).IsEqualTo(4103L);
        _ = await Assert.That(estimator.EstimateBytes(key, entry, false) - empty).IsEqualTo(4103L);
    }
}
