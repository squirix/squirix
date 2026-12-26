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

/// <summary>Eviction under LFU and estimator failures keep the total of <see cref="NodeCache{T}" /> equal to the sum of the entries it holds.</summary>
[Immutable]
public sealed class NodeCacheEvictionFootprintTests : ServerUnitTestBase
{
    private static readonly EntrySizeEstimator<string> Estimator = new();
    private static readonly SlotKey KeyA = new("ns", "a");
    private static readonly SlotKey KeyB = new("ns", "b");
    private static readonly SlotKey KeyC = new("ns", "c");
    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>An estimator that throws on an add leaves the cache as it was, an entry past its deadline included.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AddEstimatorFailureLeavesCacheUntouched(CancellationToken cancellationToken)
    {
        var armed = false;
        var clock = new FakeTimeProvider(Start);
        var cache = new NodeCache<string>(clock, CreateFailingEstimator(() => armed));
        cache.Set(KeyA, Entry("short lived", Start.UtcDateTime.AddMinutes(1)), cancellationToken);
        clock.Advance(TimeSpan.FromMinutes(2));
        armed = true;

        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => _ = c.TryAdd(KeyA, Entry("new"), CancellationToken.None));
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => _ = c.TryAdd(KeyB, Entry("other"), CancellationToken.None));

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(100L);
        _ = await Assert.That(CountOf(cache)).IsEqualTo(1);
    }

    /// <summary>Under LFU the entry just inserted can be the victim; the total then stays the sum of the entries that remain.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LfuEvictionOfNewcomerKeepsTotal(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(new FakeTimeProvider(Start), Estimator, new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lfu });
        var first = Entry("first");
        var second = Entry("second one");
        cache.Set(KeyA, first, cancellationToken);
        cache.Set(KeyB, second, cancellationToken);
        _ = cache.GetValue(KeyA, cancellationToken);
        _ = cache.GetValue(KeyB, cancellationToken);

        cache.Set(KeyC, Entry("a newcomer that is the least used"), cancellationToken);

        _ = await Assert.That(cache.GetValue(KeyC, cancellationToken).Found).IsFalse();
        _ = await Assert.That(CountOf(cache)).IsEqualTo(2);
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, first) + Cost(KeyB, second));
    }

    /// <summary>Under LFU the entry with the lowest frequency is evicted and its bytes leave the total.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LfuEvictionReleasesVictimBytes(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(new FakeTimeProvider(Start), Estimator, new AdmissionBounds { Capacity = 2, Policy = ReplacementPolicy.Lfu });
        var popular = Entry("popular");
        var third = Entry("third and larger");
        cache.Set(KeyA, popular, cancellationToken);
        cache.Set(KeyB, Entry("rarely read value"), cancellationToken);
        _ = cache.GetValue(KeyA, cancellationToken);
        _ = cache.GetValue(KeyA, cancellationToken);

        cache.Set(KeyC, third, cancellationToken);

        _ = await Assert.That(cache.GetValue(KeyB, cancellationToken).Found).IsFalse();
        _ = await Assert.That(CountOf(cache)).IsEqualTo(2);
        _ = await Assert.That(BytesOf(cache)).IsEqualTo(Cost(KeyA, popular) + Cost(KeyC, third));
    }

    /// <summary>An estimator that throws on remove-expiration leaves the deadline and the total as they were.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RemoveExpirationFailureKeepsDeadline(CancellationToken cancellationToken)
    {
        var armed = false;
        var deadline = Start.UtcDateTime.AddMinutes(5);
        var cache = new NodeCache<string>(new FakeTimeProvider(Start), CreateFailingEstimator(() => armed));
        cache.Set(KeyA, Entry("stored", deadline), cancellationToken);
        armed = true;

        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(cache, static c => _ = c.RemoveExpiration(KeyA, CancellationToken.None));

        _ = await Assert.That(BytesOf(cache)).IsEqualTo(100L);
        _ = await Assert.That(cache.GetEntryRaw(KeyA, cancellationToken)?.ExpiresUtc).IsEqualTo(deadline);
    }

    private static long BytesOf(NodeCache<string> stats) => stats.EstimatedBytes;

    private static long Cost(SlotKey key, SlotEntry<string> entry) => 40 + Estimator.EstimateBytes(key, entry, false);

    private static int CountOf(NodeCache<string> stats) => stats.EntryCount;

    private static IEntrySizeEstimator<string> CreateFailingEstimator(Func<bool> armed)
    {
        var estimator = IEntrySizeEstimator<string>.Mock(MockBehavior.Strict);
        _ = estimator.EstimateBytes(Arg.Any<SlotKey>(), Arg.Any<SlotEntry<string>>(), Arg.Any<bool>())
                     .Returns((_, _, _) => armed() ? throw new InvalidOperationException("estimator failure") : 100L);
        _ = estimator.EstimateBytes(
            Arg.Any<SlotKey>(),
            Arg.Any<string?>(),
            Arg.Any<long>(),
            Arg.Any<DateTime?>(),
            Arg.Any<TimeSpan?>(),
            Arg.Any<FrozenDictionary<string, string>?>(),
            Arg.Any<bool>()).Returns((_, _, _, _, _, _, _) => armed() ? throw new InvalidOperationException("estimator failure") : 100L);
        return estimator.Object;
    }

    private static SlotEntry<string> Entry(string value, DateTime? expiresUtc = null) => new(value, 1, expiresUtc);
}
