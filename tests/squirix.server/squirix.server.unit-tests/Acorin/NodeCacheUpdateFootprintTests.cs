using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>An update records the estimate of the entry it leaves, whatever the value, deadline and tags of the entry.</summary>
[Immutable]
public sealed class NodeCacheUpdateFootprintTests : ServerUnitTestBase
{
    private static readonly EntrySizeEstimator<SlotValue> Estimator = new();
    private static readonly SlotKey Key = new("ns", "k");
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>After an update the recorded bytes equal the full estimate of the stored entry.</summary>
    /// <param name="jsonValue">Whether the updated value is a JSON object rather than a string.</param>
    /// <param name="withDeadline">Whether the entry has a deadline.</param>
    /// <param name="withTags">Whether the entry has tags.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false, false, false)]
    [Arguments(false, true, false)]
    [Arguments(false, false, true)]
    [Arguments(false, true, true)]
    [Arguments(true, false, false)]
    [Arguments(true, true, false)]
    [Arguments(true, false, true)]
    [Arguments(true, true, true)]
    public async Task UpdateRecordsEstimateOfResultingEntry(bool jsonValue, bool withDeadline, bool withTags, CancellationToken cancellationToken)
    {
        var cache = new NodeCache<SlotValue>(new FakeTimeProvider(Start), Estimator);
        DateTime? expiresUtc = withDeadline ? Start.UtcDateTime.AddHours(1) : null;
        var tags = withTags ? new Dictionary<string, string>(StringComparer.Ordinal) { ["color"] = "blue", ["tier"] = "gold" }.ToFrozenDictionary(StringComparer.Ordinal) : null;
        cache.Set(Key, new SlotEntry<SlotValue>(SlotValue.FromText("initial"), 1, expiresUtc, tags: tags), cancellationToken);

        var updated = jsonValue
            ? SlotValue.FromJson(Encoding.UTF8.GetBytes("""{"name":"value","items":[1,2,3],"nested":{"flag":true}}"""))
            : SlotValue.FromText("a different value");
        var updatedHere = cache.Update(Key, updated, cancellationToken);

        var stored = cache.GetEntryRaw(Key, cancellationToken);
        _ = await Assert.That(updatedHere).IsTrue();
        var storedEntry = await Assert.That(stored).IsNotNull();
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Estimator.EstimateBytes(Key, new SlotEntry<SlotValue>(updated, storedEntry.Version, expiresUtc, tags: tags), false));
    }

    private static long BytesOf(NodeCache<SlotValue> stats) => stats.EstimatedBytes;
}
