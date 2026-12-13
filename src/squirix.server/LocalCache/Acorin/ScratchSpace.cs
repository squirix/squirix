using System;
using System.Threading;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed class ScratchSpace
{
    private const long MaximumMetadataReserve = 16L << 20;
    private const long MaximumCompactionReserve = 128L << 20;

    private readonly long _compactionLimit;
    private long _bytes;

    internal ScratchSpace(long capacity)
    {
        Capacity = capacity;
        _compactionLimit = capacity - Math.Min(MaximumMetadataReserve, capacity / 8);
        AppendLimit = _compactionLimit - Math.Min(MaximumCompactionReserve, capacity / 4);
    }

    internal long Bytes => Volatile.Read(ref _bytes);

    internal long Capacity { get; }

    internal long AppendLimit { get; }

    internal bool TryReserve(long bytes, bool metadata = false) => TryReserveWithin(bytes, metadata ? Capacity : AppendLimit);

    internal bool TryReserveCompaction(long bytes) => TryReserveWithin(bytes, _compactionLimit);

    internal void Release(long bytes) => Interlocked.Add(ref _bytes, -bytes);

    private bool TryReserveWithin(long bytes, long limit)
    {
        var current = Volatile.Read(ref _bytes);
        while (bytes <= limit - current)
        {
            var observed = Interlocked.CompareExchange(ref _bytes, current + bytes, current);
            if (observed == current)
                return true;
            current = observed;
        }

        return false;
    }
}
