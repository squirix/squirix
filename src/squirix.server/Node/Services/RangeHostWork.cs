using System;
using System.Threading;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>One set of physical reservations shared by all range groups on a node.</summary>
internal sealed class RangeHostWork
{
    private readonly Func<bool, CatalogHandoffLoad.Sample>? _pressure;
    private readonly CatalogHandoffThrottle.Admission? _admission;
    private readonly Slots _planning = new(1);
    private readonly Slots _stage = new(4);
    private readonly Slots _repairs = new(2);
    private readonly Slots _learners = new(1);

    internal RangeHostWork()
    {
    }

    internal RangeHostWork(Func<bool, CatalogHandoffLoad.Sample> pressure, TimeProvider clock)
    {
        _pressure = pressure;
        _admission = new CatalogHandoffThrottle.Admission(clock);
    }

    internal bool Pressured => Pressure != HandoffPressure.None;

    internal HandoffPressure Pressure => _pressure?.Invoke(false).Pressure ?? HandoffPressure.None;

    /// <summary>Gets the independent restore slot so reciprocal repairs can proceed during outbound calls.</summary>
    internal Slots Snapshot { get; } = new(1);

    internal Slots Rebuild { get; } = new(1);

    /// <summary>Gets the slots for four 1 MiB pre-images and four 4 MiB suffix scans, independent of committed work.</summary>
    internal Slots Precopy { get; } = new(4);

    internal Slots Export { get; } = new(4);

    /// <summary>Keep an indivisible larger WAL entry legal. The existing session still enforces the original RPC deadline.</summary>
    /// <param name="group">The replica group.</param>
    /// <param name="log">The replica log.</param>
    /// <param name="term">The Raft term observed for the group.</param>
    /// <returns>The replica catch-up session.</returns>
    internal static ReplicaEntryCatchUpSession CatchUp(ReplicaGroupCommitter group, IFollowerLog log, ulong term)
    {
        return group.Applier.RangeParticipant is RangeParticipant { Work.Pressured: true }
            ? new ReplicaEntryCatchUpSession(log, group.Probe.SelfId, term, 16, CatalogHandoffThrottle.MinimumBytes)
            { EntryPolicy = group.Registry.EntryPolicy }
            : new ReplicaEntryCatchUpSession(log, group.Probe.SelfId, term) { EntryPolicy = group.Registry.EntryPolicy };
    }

    /// <summary>No waiter holds a client, apply or election lock. A refusal is retried by the owning worker.</summary>
    /// <returns>A planning lease if one is available.</returns>
    internal IDisposable? AcquirePlan() => AcquirePlan(out _);

    internal bool PlanningBlocked(out CatalogHandoffLoad.Sample sample)
    {
        sample = _pressure?.Invoke(true) ?? default;
        return CatalogHandoffThrottle.Admission.Blocked(sample.Pressure);
    }

    internal IDisposable? AcquirePlan(out CatalogHandoffLoad.Sample sample)
    {
        var lease = _planning.Acquire();
        if (lease == null || _admission == null)
        {
            sample = default;
            return lease;
        }

        // The single planning slot serializes admission across all groups on this host.
        try
        {
            sample = _pressure?.Invoke(true) ?? default;
            _admission.Observe(sample.Pressure);
            if (_admission.CanStart)
            {
                _admission.Started();
                return lease;
            }
        }
        catch
        {
            lease.Dispose();
            throw;
        }

        lease.Dispose();
        return null;
    }

    internal IDisposable? AcquireStage() => _stage.Acquire(Pressured);

    internal IDisposable? AcquireCatchUp(bool learner) => learner ? _learners.Acquire() : _repairs.Acquire(Pressured);

    internal IDisposable? AcquireSnapshot(bool required) => !required && Pressured ? null : Snapshot.Acquire();

    internal sealed class Slots
    {
        private readonly int _capacity;
        private int _available;

        internal Slots(int count)
        {
            _available = _capacity = count;
        }

        internal IDisposable? Acquire(bool serial = false)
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

            internal Lease(Slots slots)
            {
                _slots = slots;
            }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _slots, null) is { } slots)
                    _ = Interlocked.Increment(ref slots._available);
            }
        }
    }
}
