using System;
using Squirix.Server.Threading;

namespace Squirix.Server.Storage.Replication;

/// <summary>Runs a node's blocking replica writes independently of other nodes and the managed thread pool.</summary>
/// <remarks>
/// Each log gate admits one operation at a time. A deferred mirror releases the gate only after its worker
/// has started. Consequently each group can have at most one queued item and FIFO orders ready groups fairly.
/// </remarks>
internal sealed class FollowerLogWriters : IDisposable
{
    private readonly DedicatedWorkerPool<FollowerLogDurable.TrackedDurableWorkBase> _pool;

    /// <summary>Initializes a new instance of the <see cref="FollowerLogWriters" /> class.</summary>
    internal FollowerLogWriters()
    {
        // The logs drain their acknowledgments before the node disposes the pool. Never join a stuck flush.
        _pool = new DedicatedWorkerPool<FollowerLogDurable.TrackedDurableWorkBase>(
            static work => work.Execute(),
            static (work, error) => work.Fail(error),
            TimeSpan.Zero,
            maximumWorkers: 16);
    }

    /// <summary>Gets the current number of journal workers for this node.</summary>
    internal int WorkerCount => _pool.WorkerCount;

    /// <inheritdoc />
    public void Dispose() => _pool.Dispose();

    /// <summary>Schedules the write or rejects it synchronously after node shutdown.</summary>
    /// <param name="work">The tracked operation owned by one group.</param>
    internal void Schedule(FollowerLogDurable.TrackedDurableWorkBase work) => ObjectDisposedException.ThrowIf(!_pool.TryPost(work), this);
}
