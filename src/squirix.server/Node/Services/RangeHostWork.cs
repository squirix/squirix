using System;
using System.Threading;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>One set of physical reservations shared by all range groups on a node.</summary>
internal sealed class RangeHostWork
{
    private readonly Func<HandoffPressure>? _pressure;
    private readonly Slots _planning = new(1);
    private readonly Slots _stage = new(4);
    private readonly Slots _repairs = new(2);
    private readonly Slots _learners = new(1);

    internal RangeHostWork(Func<HandoffPressure>? pressure = null) => _pressure = pressure;

    internal bool Pressured => _pressure != null && _pressure() != HandoffPressure.None;

    // No waiter holds a client, apply or election lock. A refusal is retried by the owning worker.
    internal IDisposable? TryPlan() => Pressured ? null : _planning.TryEnter();

    internal IDisposable? TryStage() => _stage.TryEnter(Pressured);

    internal IDisposable? TryCatchUp(bool learner) => learner ? _learners.TryEnter() : _repairs.TryEnter(Pressured);

    internal IDisposable? TrySnapshot(bool required) => !required && Pressured ? null : Snapshot.TryEnter();

    // Keep an indivisible larger WAL entry legal. The existing session still enforces the original RPC deadline.
    internal static ReplicaEntryCatchUpSession CatchUp(ReplicaGroupCommitter group, IFollowerLog log, ulong term)
    {
        return group.Applier.RangeParticipant is RangeParticipant { Work.Pressured: true }
            ? new ReplicaEntryCatchUpSession(log, group.Probe.SelfId, term, 16, CatalogHandoffThrottle.MinimumBytes)
                { EntryPolicy = group.Registry.EntryPolicy }
            : new ReplicaEntryCatchUpSession(log, group.Probe.SelfId, term) { EntryPolicy = group.Registry.EntryPolicy };
    }

    // Never queue a restore behind an outbound RPC. Reciprocal repairs must be able to enter both sinks.
    internal Slots Snapshot { get; } = new(1);

    internal Slots Rebuild { get; } = new(1);

    // Four 1 MiB pre-images and four 4 MiB suffix scans. Keep committed work independent of pre-copy.
    internal Slots Precopy { get; } = new(4);

    internal Slots Export { get; } = new(4);

    internal sealed class Slots
    {
        private readonly int _capacity;
        private int _available;

        internal Slots(int count) => _available = _capacity = count;

        internal IDisposable? TryEnter(bool serial = false)
        {
            int current;
            do
            {
                current = Volatile.Read(ref _available);
                if (current == 0 || (serial && current != _capacity))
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
