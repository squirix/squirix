using System;
using System.Buffers;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>
/// Deterministic coverage for the pending-append drain race: removal decides ownership,
/// so a drain racing an enqueue failure can never double-release the buffer or the counter slot.
/// </summary>
[Immutable]
public sealed class PendingAppendRegistryTests
{
    /// <summary>Draining marks tracked appends abandoned so staged batches are dropped, not written.</summary>
    [Test]
    public async Task DrainLatchesFailureForStagedWrites()
    {
        var registry = new PendingAppendRegistry();
        var counter = new MutableInt32();
        var buffer = ArrayPool<byte>.Shared.Rent(64);
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = JournalWorkItem.Append(buffer, 64, ack);
        registry.Track(item, buffer, 64, ack);
        _ = Interlocked.Increment(ref counter.Value);
        _ = await Assert.That(registry.Failure).IsNull();
        _ = await Assert.That(registry.WasDrained()).IsFalse();

        var failure = new InvalidOperationException("pipeline failed");
        _ = registry.FailAll(failure, NullLogger.Instance, counter);

        _ = await Assert.That(registry.Failure).IsSameReferenceAs(failure);
        _ = await Assert.That(registry.WasDrained()).IsTrue();
        _ = await Assert.That(ack.Task.Exception?.InnerException).IsSameReferenceAs(failure);
        _ = await Assert.That(counter.Value).IsEqualTo(0);
        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(1);
        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(0);
    }

    /// <summary>A failure drain takes every tracked append, so the pending counters drop to zero and a late untrack changes nothing.</summary>
    [Test]
    public async Task PendingCountersClearOnDrain()
    {
        var registry = new PendingAppendRegistry();
        var counter = new MutableInt32();
        var firstBuffer = ArrayPool<byte>.Shared.Rent(64);
        var secondBuffer = ArrayPool<byte>.Shared.Rent(64);
        var first = JournalWorkItem.Append(firstBuffer, 64);
        var second = JournalWorkItem.Append(secondBuffer, 32);
        registry.Track(first, firstBuffer, 64, null);
        registry.Track(second, secondBuffer, 32, null);
        _ = Interlocked.Add(ref counter.Value, 2);

        _ = await Assert.That(registry.FailAll(new InvalidOperationException("pipeline failed"), NullLogger.Instance, counter)).IsEqualTo(2);
        _ = await Assert.That(registry.PendingBytes).IsEqualTo(0L);
        _ = await Assert.That(registry.PendingCount).IsEqualTo(0);

        _ = await Assert.That(registry.Untrack(first, out _)).IsFalse();
        _ = await Assert.That(registry.PendingBytes).IsEqualTo(0L);
        _ = await Assert.That(registry.PendingCount).IsEqualTo(0);
        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(2);
    }

    /// <summary>The pending counters cover exactly the tracked appends: tracking adds, a winning untrack subtracts, a losing one does not.</summary>
    [Test]
    public async Task PendingCountersFollowTrackAndUntrack()
    {
        var registry = new PendingAppendRegistry();
        var firstBuffer = ArrayPool<byte>.Shared.Rent(64);
        var secondBuffer = ArrayPool<byte>.Shared.Rent(128);
        var first = JournalWorkItem.Append(firstBuffer, 40);
        var second = JournalWorkItem.Append(secondBuffer, 100);

        registry.Track(first, firstBuffer, 40, null);
        registry.Track(second, secondBuffer, 100, null);
        _ = await Assert.That(registry.PendingBytes).IsEqualTo(140L);
        _ = await Assert.That(registry.PendingCount).IsEqualTo(2);

        _ = await Assert.That(registry.Untrack(first, out _)).IsTrue();
        _ = await Assert.That(registry.Failure).IsNull();
        _ = await Assert.That(registry.WasDrained()).IsFalse();
        _ = await Assert.That(registry.PendingBytes).IsEqualTo(100L);
        _ = await Assert.That(registry.PendingCount).IsEqualTo(1);

        _ = await Assert.That(registry.Untrack(first, out _)).IsFalse();
        _ = await Assert.That(registry.PendingBytes).IsEqualTo(100L);
        _ = await Assert.That(registry.PendingCount).IsEqualTo(1);

        _ = await Assert.That(registry.Untrack(second, out _)).IsTrue();
        _ = await Assert.That(registry.PendingBytes).IsEqualTo(0L);
        _ = await Assert.That(registry.PendingCount).IsEqualTo(0);

        ArrayPool<byte>.Shared.ReturnCleared(firstBuffer);
        ArrayPool<byte>.Shared.ReturnCleared(secondBuffer);
    }

    /// <summary>
    /// A drain racing a failed enqueue wins: the late untrack loses, nothing is released twice,
    /// and the quarantined buffer returns to the pool exactly once.
    /// </summary>
    [Test]
    public async Task TakeAllBeatsUntrackForCleanup()
    {
        var registry = new PendingAppendRegistry();
        var counter = new MutableInt32();
        var buffer = ArrayPool<byte>.Shared.Rent(64);
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = JournalWorkItem.Append(buffer, 64, ack);
        registry.Track(item, buffer, 64, ack);
        _ = Interlocked.Increment(ref counter.Value);

        var failure = new InvalidOperationException("pipeline failed");
        var drained = registry.FailAll(failure, NullLogger.Instance, counter);

        _ = await Assert.That(drained).IsEqualTo(1);
        _ = await Assert.That(ack.Task.Exception?.InnerException).IsSameReferenceAs(failure);
        _ = await Assert.That(counter.Value).IsEqualTo(0);
        _ = await Assert.That(registry.IsAbandoned(item)).IsTrue();

        // The producer-side enqueue failure loses the race: it must release nothing.
        _ = await Assert.That(registry.Untrack(item, out _)).IsFalse();
        _ = await Assert.That(counter.Value).IsEqualTo(0);

        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(1);
        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(0);
    }

    /// <summary>Tracking after a drain fails fast with the latched failure.</summary>
    [Test]
    public async Task TrackAfterDrainFailsFast()
    {
        var registry = new PendingAppendRegistry();
        var counter = new MutableInt32();
        var failure = new InvalidOperationException("pipeline failed");
        var buffer = ArrayPool<byte>.Shared.Rent(64);
        var item = JournalWorkItem.Append(buffer, 64);
        registry.Track(item, buffer, 64, null);
        _ = Interlocked.Increment(ref counter.Value);
        _ = registry.FailAll(failure, NullLogger.Instance, counter);
        _ = await Assert.That(counter.Value).IsEqualTo(0);
        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(1);

        var lateBuffer = ArrayPool<byte>.Shared.Rent(64);
        try
        {
            var late = JournalWorkItem.Append(lateBuffer, 64);
            var thrown = NodeExceptionAssert.For<InvalidOperationException>().Throws(
                (Registry: registry, Item: late, Buffer: lateBuffer),
                static state => state.Registry.Track(state.Item, state.Buffer, 64, null));

            _ = await Assert.That(thrown).IsSameReferenceAs(failure);
        }
        finally
        {
            ArrayPool<byte>.Shared.ReturnCleared(lateBuffer);
        }
    }

    /// <summary>A completion racing a drain wins: the drain finds nothing, the ack stays owned by the thread.</summary>
    [Test]
    public async Task UntrackBeatsTakeAllForCleanup()
    {
        var registry = new PendingAppendRegistry();
        var counter = new MutableInt32();
        var buffer = ArrayPool<byte>.Shared.Rent(64);
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var item = JournalWorkItem.Append(buffer, 64, ack);
        registry.Track(item, buffer, 64, ack);
        _ = Interlocked.Increment(ref counter.Value);

        _ = await Assert.That(registry.Untrack(item, out var removed)).IsTrue();
        var entry = await Assert.That(removed).IsNotNull();
        _ = await Assert.That(entry.FrameBytes).IsSameReferenceAs(buffer);
        _ = Interlocked.Decrement(ref counter.Value);
        ArrayPool<byte>.Shared.ReturnCleared(buffer);

        _ = await Assert.That(registry.WasDrained()).IsFalse();
        var drained = registry.FailAll(new InvalidOperationException("pipeline failed"), NullLogger.Instance, counter);

        _ = await Assert.That(drained).IsEqualTo(0);
        _ = await Assert.That(registry.WasDrained()).IsTrue();
        _ = await Assert.That(ack.Task.IsCompleted).IsFalse();
        _ = await Assert.That(counter.Value).IsEqualTo(0);
        _ = await Assert.That(registry.ReturnQuarantinedBuffers()).IsEqualTo(0);
    }
}
