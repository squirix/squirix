using System;
using System.Collections.Frozen;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Every <see cref="NodeCache{T}" /> operation that stores, resizes or drops an entry moves its estimated bytes by the estimate of that entry.</summary>
[Immutable]
public sealed class NodeCacheFootprintTests : ServerUnitTestBase
{
    private static readonly EntrySizeEstimator<string> Estimator = new();
    private static readonly SlotKey KeyA = new("ns", "a");
    private static readonly SlotKey KeyB = new("ns", "b");
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>An add over an entry past its deadline releases the old entry and records the new one.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AddOverExpiredEntryReplacesEstimate(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(Start);
        var cache = Create(clock);
        var replacement = Entry("new");
        cache.Set(KeyA, Entry("short lived and fairly long", Start.UtcDateTime.AddMinutes(1)), cancellationToken);
        clock.Advance(TimeSpan.FromMinutes(2));

        _ = await Assert.That(cache.TryAdd(KeyA, replacement, cancellationToken)).IsTrue();

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, replacement));
    }

    /// <summary>An add records the estimate of the entry; a refused add changes nothing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AddRecordsEstimate(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start));
        var entry = Entry("value");

        _ = await Assert.That(cache.TryAdd(KeyA, entry, cancellationToken)).IsTrue();
        _ = await Assert.That(cache.TryAdd(KeyA, Entry("a much longer value"), cancellationToken)).IsFalse();

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, entry));
    }

    /// <summary>Under committed expiry an entry past its deadline stays counted until a committed record removes it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CommittedExpiryKeepsEstimateUntilRemoved(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(Start);
        var cache = Create(clock, null, DeadlineAuthority.CommittedRecords);
        var entry = Entry("short lived", Start.UtcDateTime.AddMinutes(1));
        cache.Set(KeyA, entry, cancellationToken);
        clock.Advance(TimeSpan.FromMinutes(2));

        _ = cache.GetValue(KeyA, cancellationToken);
        var afterRead = BytesOf(cache);
        _ = await cache.RemoveRecoveryAsync(KeyA, cancellationToken);

        _ = await Assert.That(afterRead).IsEqualTo(Cost(KeyA, entry));
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(0L);
    }

    /// <summary>An estimator that throws on an update or a first touch leaves the eviction order as it was: the oldest entry is still the one evicted.</summary>
    /// <param name="touch">Whether the failing operation is a touch rather than an update.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EstimatorFailureKeepsEvictionOrder(bool touch, CancellationToken cancellationToken)
    {
        var armed = false;
        var estimator = IEntrySizeEstimator<string>.Mock(MockBehavior.Strict);
        _ = estimator.EstimateBytes(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<bool>())
                     .Returns((_, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.EstimateBytes(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<bool>()).Returns((_, _, _, _, _, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.MeasureValue(Arg.Any<string?>()).Returns(0L);
        _ = estimator.EstimateBytesForMeasuredValue(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<long>())
                     .Returns((_, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.EstimateBytesForMeasuredValue(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<long>()).Returns((_, _, _, _, _, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        var cache = new NodeCache<string>(new FakeTimeProvider(Start), estimator.Object, new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lru });
        cache.Set(KeyA, Entry("oldest"), cancellationToken);
        cache.Set(KeyB, Entry("newest"), cancellationToken);
        armed = true;

        _ = touch
            ? NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => _ = c.Touch(KeyA, TimeSpan.FromMinutes(1), CancellationToken.None))
            : NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => _ = c.Update(KeyA, "updated", CancellationToken.None));

        armed = false;
        cache.Set(new SlotKey("ns", "c"), Entry("third"), cancellationToken);

        _ = await Assert.That(cache.GetEntryRaw(KeyA, cancellationToken)).IsNull();
        _ = await Assert.That(cache.GetEntryRaw(KeyB, cancellationToken)?.Value).IsEqualTo("newest");
    }

    /// <summary>An eviction subtracts the bytes recorded for the evicted entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EvictionReleasesEstimate(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start), new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo });
        var newest = Entry("newest value");
        cache.Set(KeyA, Entry("a much longer value that goes first"), cancellationToken);

        cache.Set(KeyB, newest, cancellationToken);

        _ = await Assert.That(cache.GetValue(KeyA, cancellationToken).Found).IsFalse();
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(40 + Cost(KeyB, newest));
    }

    /// <summary>A read that drops an entry past its deadline releases its bytes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LazyExpiryReleasesEstimate(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(Start);
        var cache = Create(clock);
        var live = Entry("live");
        cache.Set(KeyA, Entry("short lived", Start.UtcDateTime.AddMinutes(1)), cancellationToken);
        cache.Set(KeyB, live, cancellationToken);
        clock.Advance(TimeSpan.FromMinutes(2));

        var read = cache.GetValue(KeyA, cancellationToken);

        _ = await Assert.That(read.Found).IsFalse();
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyB, live));
    }

    /// <summary>A recovery insert records the estimate of the entry, and inserting the key again replaces it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecoveryInsertRecordsEstimate(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start));
        var first = Entry("first");
        var second = Entry("second and longer");

        await cache.InsertRecoveryAsync(KeyA, first, cancellationToken);
        var afterFirst = BytesOf(cache);
        await cache.InsertRecoveryAsync(KeyA, second, cancellationToken);

        _ = await Assert.That(afterFirst).IsEqualTo(Cost(KeyA, first));
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, second));
    }

    /// <summary>Removing the expiration of an entry takes the deadline out of its estimate.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpirationReleasesDeadlineEstimate(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start));
        cache.Set(KeyA, Entry("value", Start.UtcDateTime.AddMinutes(5)), cancellationToken);

        _ = await Assert.That(cache.RemoveExpiration(KeyA, cancellationToken)).IsTrue();

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, Entry("value")));
    }

    /// <summary>A remove subtracts the bytes recorded for the entry; removing an absent key subtracts nothing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveReleasesEstimate(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start));
        var other = Entry("other");
        cache.Set(KeyA, Entry("value"), cancellationToken);
        cache.Set(KeyB, other, cancellationToken);

        _ = cache.Remove(KeyA, cancellationToken);
        _ = cache.Remove(KeyA, cancellationToken);

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyB, other));

        _ = await Assert.That(await cache.RemoveRecoveryAsync(KeyB, cancellationToken)).IsTrue();
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(0L);
    }

    /// <summary>A set over an entry moves the total by the difference of the two estimates.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReplaceMovesByEstimateDelta(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start));
        var small = Entry("a");
        var large = Entry("a much longer value");

        cache.Set(KeyA, small, cancellationToken);
        var before = BytesOf(cache);
        cache.Set(KeyA, large, cancellationToken);

        _ = await Assert.That(before).IsEqualTo(Cost(KeyA, small));
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(before + Cost(KeyA, large) - Cost(KeyA, small));
    }

    /// <summary>Promoting a uniform page to per-slot charges and versions preserves its other occupants and clears a recycled slot.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReusePreservesChargesAndVersions(CancellationToken cancellationToken)
    {
        const long large = 1L << 40;
        var estimator = IEntrySizeEstimator<string>.Mock(MockBehavior.Strict);
        _ = estimator.EstimateBytes(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<bool>())
                     .Returns(static (_, entry, _) => string.Equals(entry.Value, "large", StringComparison.Ordinal) ? large : 7L);
        _ = estimator.EstimateBytes(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<bool>()).Returns(static (_, value, _, _, _, _, _) => string.Equals(value, "large", StringComparison.Ordinal) ? large : 7L);
        var cache = new NodeCache<string>(TimeProvider.System, estimator.Object);
        cache.Set(KeyA, Entry("first"), cancellationToken);
        cache.Set(KeyB, Entry("second"), cancellationToken);
        cache.Set(KeyB, new SlotEntry<string>("large", long.MaxValue), cancellationToken);
        _ = await Assert.That(cache.GetEntry(KeyA, cancellationToken)?.Version).IsEqualTo(1L);
        _ = await Assert.That(cache.GetEntry(KeyB, cancellationToken)?.Version).IsEqualTo(long.MaxValue);
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(large + 7);
        _ = await Assert.That(cache.Remove(KeyB, cancellationToken)).IsTrue();
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(7L);
        cache.Set(KeyB, Entry("replacement"), cancellationToken);
        _ = await Assert.That(cache.GetEntry(KeyB, cancellationToken)?.Version).IsEqualTo(1L);
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(14L);
    }

    /// <summary>An estimator that throws on a set leaves the cache as it was, for a new key and for a key already stored.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SetEstimatorFailureLeavesCacheUntouched(CancellationToken cancellationToken)
    {
        var armed = false;
        var estimator = IEntrySizeEstimator<string>.Mock(MockBehavior.Strict);
        _ = estimator.EstimateBytes(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<bool>())
                     .Returns((_, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.EstimateBytes(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<bool>()).Returns((_, _, _, _, _, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        var cache = new NodeCache<string>(new FakeTimeProvider(Start), estimator.Object);
        cache.Set(KeyA, Entry("stored"), cancellationToken);
        armed = true;

        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => c.Set(KeyB, Entry("new"), CancellationToken.None));
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => c.Set(KeyA, Entry("replacement"), CancellationToken.None));

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(100L);
        _ = await Assert.That(CountOf(cache)).IsEqualTo(1);
        _ = await Assert.That(cache.GetValue(KeyA, cancellationToken).Value).IsEqualTo("stored");
    }

    /// <summary>A touch that gives an entry its first deadline adds the deadline to its estimate; touching again changes nothing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TouchRecordsDeadlineEstimate(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(Start);
        var cache = Create(clock);
        cache.Set(KeyA, Entry("value"), cancellationToken);
        var withDeadline = Cost(KeyA, Entry("value", Start.UtcDateTime.AddMinutes(5)));

        _ = await Assert.That(cache.Touch(KeyA, TimeSpan.FromMinutes(5), cancellationToken)).IsTrue();
        var afterFirst = BytesOf(cache);
        _ = await Assert.That(cache.Touch(KeyA, TimeSpan.FromMinutes(10), cancellationToken)).IsTrue();

        _ = await Assert.That(afterFirst).IsEqualTo(withDeadline);
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(withDeadline);
    }

    /// <summary>An estimator that throws on an update leaves the stored value and the total as they were.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateEstimatorFailureKeepsEntry(CancellationToken cancellationToken)
    {
        var armed = false;
        var estimator = IEntrySizeEstimator<string>.Mock(MockBehavior.Strict);
        _ = estimator.EstimateBytes(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<bool>())
                     .Returns((_, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.EstimateBytes(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<bool>()).Returns((_, _, _, _, _, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.MeasureValue(Arg.Any<string?>()).Returns(0L);
        _ = estimator.EstimateBytesForMeasuredValue(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<long>())
                     .Returns((_, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.EstimateBytesForMeasuredValue(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<long>()).Returns((_, _, _, _, _, _, _) => armed ? throw new InvalidOperationException("estimator failure") : 100L);
        var cache = new NodeCache<string>(new FakeTimeProvider(Start), estimator.Object);
        cache.Set(KeyA, Entry("stored"), cancellationToken);
        armed = true;

        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => _ = c.Update(KeyA, "updated", CancellationToken.None));

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(100L);
        _ = await Assert.That(cache.GetValue(KeyA, cancellationToken).Value).IsEqualTo("stored");
    }

    /// <summary>An update re-estimates the stored entry with the new value.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateRecordsNewValueEstimate(CancellationToken cancellationToken)
    {
        var cache = Create(new FakeTimeProvider(Start));
        const string updated = "a much longer value";
        cache.Set(KeyA, Entry("a", Start.UtcDateTime.AddMinutes(5)), cancellationToken);

        _ = await Assert.That(cache.Update(KeyA, updated, cancellationToken)).IsTrue();

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, Entry(updated, Start.UtcDateTime.AddMinutes(5))));
    }

    private static long BytesOf(NodeCache<string> stats) => stats.EstimatedBytes;

    private static long Cost(SlotKey key, SlotEntry<string> entry) => Estimator.EstimateBytes(key, entry, false);

    private static int CountOf(NodeCache<string> stats) => stats.EntryCount;

    private static NodeCache<string> Create(TimeProvider clock, AdmissionBounds? eviction = null, DeadlineAuthority expiry = DeadlineAuthority.LocalClock) =>
        new(clock, Estimator, eviction, expiry);

    private static SlotEntry<string> Entry(string value, DateTime? expiresUtc = null) => new(value, 1, expiresUtc);
}
