using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Checks the WAL envelope against configured segment sizes.</summary>
[Immutable]
public sealed class JournalSegmentRollCapacityTests
{
    /// <summary>Every pending block reserves room for its own roll, including across independent lanes.</summary>
    /// <param name="count">Number of pending writes.</param>
    /// <param name="delta">Available bytes relative to a complete additional reservation.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The initial reservations do not fit.</exception>
    [Test]
    [Arguments(1, -1)]
    [Arguments(1, 0)]
    [Arguments(1, 1)]
    [Arguments(8, -1)]
    [Arguments(8, 0)]
    [Arguments(8, 1)]
    [Arguments(32, -1)]
    [Arguments(32, 0)]
    [Arguments(32, 1)]
    public async Task PendingRollBudget(int count, int delta, CancellationToken token)
    {
        const int payload = 128;
        var header = WalBlockHeader.Segment.Length;
        var cost = payload + WalBlockHeader.Size + WalBlockHeader.TrailerSize + header;
        var total = header + ((count + 1) * cost) + delta;
        var queue = new WalReadyQueue(count + 1, 1, 1048576, total, cost, TimeProvider.System);
        queue.RestoreDisk(header);
        var pending = new WalReservation[count];
        for (var i = 0; i < count; i++)
        {
            if (!queue.TryTake(i, payload, 1, token, out var item))
                throw new InvalidOperationException("Initial reservation failed.");

            pending[i] = item;
            _ = await Assert.That(queue.DiskBytes).IsEqualTo(header + ((i + 1) * cost));
        }

        var bytes = queue.MemoryBytes;
        _ = await Assert.That(queue.TryTake(count, payload, 1, token, out var next)).IsEqualTo(delta >= 0);
        _ = await Assert.That(queue.DiskBytes).IsLessThanOrEqualTo(total);
        next?.Abort();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(bytes);
        for (var i = count - 1; i >= 0; i--)
        {
            pending[i].Abort();
            _ = await Assert.That(queue.DiskBytes).IsEqualTo(header + (i * cost));
        }

        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.Outstanding).IsEqualTo(0);
    }

    /// <summary>The segment-count ceiling can reject new reservations before the absolute volume limit.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SegmentCeilingBeforeVolumeLimit(CancellationToken token)
    {
        var queue = new WalReadyQueue(1, 2, 4096, 4096, 512, TimeProvider.System);
        queue.RestoreDisk(512);
        var exact = 512 + 64 + WalReadyQueue.Envelope + WalBlockHeader.Segment.Length;
        queue.DiskCeiling = exact - 1;
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(512L);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        queue.DiskCeiling = exact;
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var item)).IsTrue();
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(exact);
        item!.Abort();
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(512L);
    }

    /// <summary>Both cache entries and recorded replies must fit in a minimum-sized segment.</summary>
    [Test]
    public async Task SmallestSegmentHoldsLargestRecord()
    {
        var policy = new JournalSegmentPolicy(new PersistenceOptions { JournalMaxSegmentMb = JournalSegmentLimits.MinSegmentMb });
        var overhead = WalBlockHeader.Segment.Length + WalBlockHeader.Size + WalBlockHeader.TrailerSize + JournalSegmentLimits.MaxFrameOverheadBytes;
        _ = await Assert.That(policy.MaxSegmentBytes).IsGreaterThanOrEqualTo(EntryLimitKit.LargeFixtureBytes + overhead);
        _ = await Assert.That(policy.MaxSegmentBytes).IsGreaterThanOrEqualTo(EntryLimits.MaxSendMessageSizeBytes + overhead);
    }

    /// <summary>A complete block fits exactly at the boundary and rolls if one more byte is already occupied.</summary>
    [Test]
    public async Task RollAtBlockBoundary()
    {
        var record = BinaryJournalTestSegmentWriter.BuildPutRecord(1, "key", "value");
        var block = PreparedWalBlock.Prepare([record]);
        var capacity = new JournalSegmentPolicy(new PersistenceOptions()).MaxSegmentBytes;
        var used = capacity - block.TotalLength;
        _ = await Assert.That(block.RequiresRoll(used, capacity)).IsFalse();
        _ = await Assert.That(block.RequiresRoll(used + 1, capacity)).IsTrue();
    }
}
