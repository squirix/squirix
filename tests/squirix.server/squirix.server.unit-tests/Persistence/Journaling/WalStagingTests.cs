using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Checks WAL buffer allocation and group boundaries on the synchronous writer thread.</summary>
[Immutable]
public sealed class WalStagingTests
{
    /// <summary>A larger second batch still shares one write and sync without allocating the full window.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The queue refused an expected write.</exception>
    [Test]
    public async Task SmallBatchesAvoidFullWindowAllocation(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-staging");
        var path = Path.Join(dir, "segment");
        var queue = new WalReadyQueue(1, 4, 65536, 65536, 4096, TimeProvider.System);
        var window = new WalFlushWindow(4, new PersistenceOptions().JournalWriteBatch);
        using var file = new StallableJournalSegmentWriter();
        var key = CacheKey.Default("small");
        var before = GC.GetAllocatedBytesForCurrentThread();
        using var writer = new WalGroupWriter(queue, file, _ => path, window);
        Append();
        _ = writer.Step();
        Append();
        Append();
        Append();
        _ = writer.Step();
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        queue.Close();
        writer.Run();

        _ = await Assert.That(allocated).IsLessThan(long.CreateChecked(window.MaxBytes));
        _ = await Assert.That(writer.DurableThrough).IsEqualTo(4UL);
        _ = await Assert.That(file.WriteCount).IsEqualTo(3);
        _ = await Assert.That(file.FlushCount).IsEqualTo(2);
        await using var input = File.OpenRead(path);
        _ = await Assert.That(WalBlockScanner.Scan(input, 1, false, static _ => { }).NextSequence).IsEqualTo(5UL);

        void Append()
        {
            if (!queue.TryTake(0, 64, 1, token, out var item))
                throw new InvalidOperationException("Admission refused.");

            item.PublishRemove(key);
        }
    }
}
