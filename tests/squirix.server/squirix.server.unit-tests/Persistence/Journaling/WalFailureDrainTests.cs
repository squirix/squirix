using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Verifies failure delivery across successive WAL writer steps.</summary>
[Immutable]
public sealed class WalFailureDrainTests
{
    /// <summary>Queued writes retain the first failure without collecting earlier callers' stack frames.</summary>
    /// <param name="competing">Whether another pipeline failure wins while the first write is in flight.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DrainPreservesFailureAndStack(bool competing, CancellationToken token)
    {
        const int count = 4;
        var window = new WalApplyWindow(count, 0);
        var queue = new WalReadyQueue(1, count, 65536, 65536, 4096, TimeProvider.System, window);
        var sync = new IOException("sync");
        var latched = competing ? new IOException("pipeline") : sync;
        using var file = new FlushSegmentWriter(sync);
        using var writer = new WalGroupWriter(queue, file, OpenSegment, new WalFlushWindow(1, 512));
        var items = new WalReservation[count];
        for (var i = 0; i < items.Length; i++)
        {
            items[i] = await queue.TakeAsync(0, 64, token);
            items[i].PublishRemove(CacheKey.Default("key"));
        }

        int? depth = null;
        foreach (var item in items)
        {
            // Observe each fault before the writer publishes the next one.
            _ = writer.Step();
            var error = await NodeAsyncAssert.ThrowsAsync<IOException, ulong>(item.Completion, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(error).IsSameReferenceAs(item == items[0] ? sync : latched);
            if (ReferenceEquals(error, latched))
            {
                var frames = new StackTrace(error).FrameCount;
                depth ??= frames;
                _ = await Assert.That(frames).IsEqualTo(depth.Value);
            }
        }

        _ = await Assert.That(queue.Failure).IsSameReferenceAs(latched);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(window.Available).IsEqualTo(count);
        _ = await Assert.That(writer.DurableThrough).IsEqualTo(0UL);

        string OpenSegment(ulong first)
        {
            if (competing)
                queue.Latch(latched);

            return first.ToString(CultureInfo.InvariantCulture);
        }
    }
}
