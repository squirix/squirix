using System.Threading;

namespace Squirix.Server.Storage.Replication;

/// <summary>One sampling interval per open log. These counters never participate in durability decisions.</summary>
internal sealed class GroupResourceCounters
{
    private long _appendBytes;
    private long _transferBytes;
    private long _writtenBytes;
    private long _peakFlush;

    internal void RecordWrite(int bytes) => _ = Interlocked.Add(ref _writtenBytes, bytes);

    internal void RecordFlush(long ticks)
    {
        var previous = Volatile.Read(ref _peakFlush);
        while (previous < ticks)
        {
            var found = Interlocked.CompareExchange(ref _peakFlush, ticks, previous);
            if (found == previous)
                return;
            previous = found;
        }
    }

    internal void RecordReplication(long ordinary, long transfer)
    {
        if (ordinary > 0)
            _ = Interlocked.Add(ref _appendBytes, ordinary);
        if (transfer > 0)
            _ = Interlocked.Add(ref _transferBytes, transfer);
    }

    internal Sample Drain() => new(
        Interlocked.Exchange(ref _appendBytes, 0),
        Interlocked.Exchange(ref _transferBytes, 0),
        Interlocked.Exchange(ref _writtenBytes, 0),
        Interlocked.Exchange(ref _peakFlush, 0));

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
    internal readonly record struct Sample(long AppendBytes, long TransferBytes, long DiskBytes, long FlushTicks);
}
