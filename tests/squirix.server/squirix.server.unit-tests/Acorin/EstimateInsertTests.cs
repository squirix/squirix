using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Attributes;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Insert accounting uses a known encoded length directly and measures only when no length is known or a relative expiration must be resolved.</summary>
[Immutable]
public sealed class EstimateInsertTests
{
    /// <summary>Set, add and recovery insert with a known encoded length account exactly that length, replacing any previous accounting for the key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task KnownLengthReachesEstimator(CancellationToken cancellationToken)
    {
        var estimator = new RecordingEstimator();
        var cache = new NodeCache<SlotValue>(TimeProvider.System, estimator);
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText("v"));

        cache.Set(new SlotKey("ns", "a"), entry, cancellationToken, 1000);
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(1000L);

        _ = await Assert.That(cache.TryAdd(new SlotKey("ns", "b"), entry, cancellationToken, 20)).IsTrue();
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(1020L);

        await cache.InsertRecoveryAsync(new SlotKey("ns", "a"), entry, cancellationToken, 5);
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(25L);
    }

    /// <summary>With a known encoded length and no relative expiration, the estimator is asked for the encoded length and never measures the entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task KnownLengthSkipsMeasuring(CancellationToken cancellationToken)
    {
        var estimator = new RecordingEstimator();
        var cache = new NodeCache<SlotValue>(TimeProvider.System, estimator);
        var key = new SlotKey("ns", "k");

        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("v")), cancellationToken, 4242);

        _ = await Assert.That(estimator.ForEncodedLengthCalls).IsEqualTo(1);
        _ = await Assert.That(estimator.EstimateBytesCalls).IsEqualTo(0);
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(4242L);
    }

    /// <summary>A relative expiration is resolved to a deadline the known length does not cover, so the entry is measured even when a length is known.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RelativeExpirationIsMeasured(CancellationToken cancellationToken)
    {
        var estimator = new RecordingEstimator();
        var cache = new NodeCache<SlotValue>(TimeProvider.System, estimator);
        var key = new SlotKey("ns", "k");
        var entry = new SlotEntry<SlotValue>(SlotValue.FromText("v")) { Expiration = TimeSpan.FromMinutes(1) };

        cache.Set(key, entry, cancellationToken, 4242);

        _ = await Assert.That(estimator.EstimateBytesCalls).IsEqualTo(1);
        _ = await Assert.That(estimator.ForEncodedLengthCalls).IsEqualTo(0);
        _ = await Assert.That(cache.EstimatedBytes).IsEqualTo(7777L);
    }

    /// <summary>Without a known encoded length, the entry is measured.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnknownLengthIsMeasured(CancellationToken cancellationToken)
    {
        var estimator = new RecordingEstimator();
        var cache = new NodeCache<SlotValue>(TimeProvider.System, estimator);
        var key = new SlotKey("ns", "k");

        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("v")), cancellationToken);

        _ = await Assert.That(estimator.EstimateBytesCalls).IsEqualTo(1);
        _ = await Assert.That(estimator.ForEncodedLengthCalls).IsEqualTo(0);
    }

    private sealed class RecordingEstimator : IEntrySizeEstimator<SlotValue>
    {
        internal int EstimateBytesCalls { get; private set; }

        internal int ForEncodedLengthCalls { get; private set; }

        public long EstimateBytes(SlotKey key, SlotEntry<SlotValue> entry, bool payloadIsCounter)
        {
            EstimateBytesCalls++;
            return 7777;
        }

        public long EstimateBytesForEncodedLength(SlotKey key, SlotEntry<SlotValue> entry, int knownEncodedLength)
        {
            ForEncodedLengthCalls++;
            return knownEncodedLength;
        }

        public long EstimateBytesForMeasuredValue(SlotKey key, SlotEntry<SlotValue> entry, long measuredValue) => measuredValue;

        public bool HasUnknownPayloadMagnitude(SlotEntry<SlotValue> entry, bool isCounter) => false;

        public long MeasureValue(SlotValue value) => 0;
    }
}
