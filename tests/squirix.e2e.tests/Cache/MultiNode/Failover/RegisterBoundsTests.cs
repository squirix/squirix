using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.RegisterTestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cache.MultiNode.Failover;

/// <summary>Exercises register visibility at the boundaries of reads and writes.</summary>
public sealed class RegisterBoundsTests
{
    /// <summary>Each stale or invented value must be rejected even in shuffled input.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ShuffledReadsKeepTheirIntervals(CancellationToken token)
    {
        RegisterWrite[] writes = [new("k", 9, 20, 25, true), new("k", 1, 1, 5, true), new("k", 4, 6, 7, false)];
        RegisterRead[] reads = [new("k", 30, 100, 0), new("k", 10, 100, 0), new("k", 15, 100, 7), new("k", 26, 100, 9), new("k", 27, 100, 4)];

        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, reads, token)).HasSingleItem();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, reads[3..], token)).IsEmpty();
        foreach (var read in reads[..3])
            _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, [read], token)).HasSingleItem();
    }

    /// <summary>Check each observation separately so one impossible read cannot hide a second incorrect verdict.</summary>
    /// <param name="writeCount">The number of sequential writes in each history.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    public async Task ShuffledWritesPreserveVisibility(int writeCount, CancellationToken token)
    {
        var writes = new RegisterWrite[writeCount];
        var reads = OverlappingReads();
        for (var mask = 0; mask < 1 << writeCount; mask++)
        {
            for (var i = 0; i < writes.Length; i++)
                writes[writes.Length - i - 1] = new RegisterWrite("k", (i * 3) + 2, i * 10, (i * 10) + 3, (mask & (1 << i)) != 0);

            for (var i = 0; i < reads.Count; i++)
            {
                var read = reads[i];
                var expected = Visible(writes, in read);
                var violations = await RegisterLinearizability.CheckAsync(writes, [read], token);
                _ = await Assert.That(violations.Count == 0).IsEqualTo(expected).Because($"writes={writeCount}, acknowledgements={mask}, read={read}");
            }
        }
    }

    /// <summary>All writes ending exactly at a read's start still overlap it; one tick later the highest acknowledged value is required.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task TiedWriteEndsUseStrictReadBoundary(CancellationToken token)
    {
        RegisterWrite[] writes = [new("k", 1, 10, 20, true), new("k", 9, 20, 20, true)];
        RegisterRead[] reads = [new("k", 20, 30, 0), new("k", 21, 30, 0)];

        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, [reads[0]], token)).IsEmpty();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, [reads[1]], token)).HasSingleItem();
        _ = await Assert.That(await RegisterLinearizability.CheckAsync(writes, reads, token)).HasSingleItem();
    }

    private static bool Visible(RegisterWrite[] writes, in RegisterRead read)
    {
        // Writes are in reverse chronological order. A timeout can still apply after a later acknowledgement.
        var overwritten = false;
        foreach (var write in writes)
        {
            if (write.Value == read.Observed)
                return write.Start <= read.End && (!write.Acked || !overwritten);
            overwritten |= write.Acked && write.End < read.Start;
        }

        return read.Observed == 0 && !overwritten;
    }

    private static List<RegisterRead> OverlappingReads()
    {
        long[] starts = [20, 14, 13, 4, 3, -1];
        long[] ends = [20, 23, 30, 40, 41, 50];
        long[] observed = [long.MinValue, -1, 0, 1, 2, 5, 8, 11, 14, long.MaxValue];
        var reads = new List<RegisterRead>();
        foreach (var start in starts)
            foreach (var end in ends)
                foreach (var value in observed)
                    reads.Add(new RegisterRead("k", start, end, value));

        return reads;
    }
}
