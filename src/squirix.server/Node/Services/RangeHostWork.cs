using System;
using System.Threading;

namespace Squirix.Server.Node.Services;

/// <summary>One set of physical reservations shared by all range groups on a node.</summary>
internal sealed class RangeHostWork
{
    // Never queue a restore behind an outbound RPC. Reciprocal repairs must be able to enter both sinks.
    internal Slots Snapshot { get; } = new(1);

    internal Slots Rebuild { get; } = new(1);

    // Four 1 MiB pre-images and four 4 MiB suffix scans. Keep committed work independent of pre-copy.
    internal Slots Precopy { get; } = new(4);

    internal Slots Export { get; } = new(4);

    internal sealed class Slots
    {
        private int _available;

        internal Slots(int count) => _available = count;

        internal IDisposable? TryEnter()
        {
            int current;
            do
            {
                current = Volatile.Read(ref _available);
                if (current == 0)
                    return null;
            }
            while (Interlocked.CompareExchange(ref _available, current - 1, current) != current);
            return new Lease(this);
        }

        private sealed class Lease : IDisposable
        {
            private Slots? _slots;

            internal Lease(Slots slots) => _slots = slots;

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _slots, null) is { } slots)
                    _ = Interlocked.Increment(ref slots._available);
            }
        }
    }
}
