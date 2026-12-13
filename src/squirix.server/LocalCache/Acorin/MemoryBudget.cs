using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Errors;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Reserves growth against the node limit without serializing group writes.</summary>
[ThreadSafe]
internal sealed class MemoryBudget
{
    private readonly long _threshold;
    private long _charged;

    internal MemoryBudget(long threshold)
    {
        _threshold = threshold;
    }

    internal void Change(long bytes)
    {
        if (bytes != 0)
            _ = Interlocked.Add(ref _charged, bytes);
    }

    internal void Reserve(long growth, bool isTryAdd)
    {
        var before = Volatile.Read(ref _charged);
        while (true)
        {
            var wasCritical = before >= _threshold;
            if (wasCritical || growth >= _threshold - before)
                throw new ResourceExhaustedException(wasCritical, isTryAdd);

            var observed = Interlocked.CompareExchange(ref _charged, before + growth, before);
            if (observed == before)
                return;

            before = observed;
        }
    }
}
