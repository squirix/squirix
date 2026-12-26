using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Attributes;

namespace Squirix.Server.Node.Services;

/// <summary>The writes of one replica group that wait for a commit batch, and the flag that says whether a leader is combining them.</summary>
/// <remarks>
///     <para>
///     A write that finds no leader leads and is never queued; the others queue behind it. The leader takes the commit gate, forms one batch from the queue,
///     commits it, and hands the role to the first request still queued, or clears the flag when there is none. Both the flag and the queue change under one
///     lock, so a request is either queued behind a leader that is yet to hand over, or leads itself.
///     </para>
///     <para>Only the leader reads the head and removes it; the other callers add at the tail and cancel their own queued request.</para>
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaCommitQueue
{
    private readonly LinkedList<ReplicaCommitRequestBase> _queue = [];
    private readonly Lock _sync = new();
    private bool _combining;
    private long _commitRounds;
    private long _committedEntries;

    /// <summary>Gets a value indicating whether queued writes are waiting for the foreground commit path.</summary>
    internal bool HasWaiters
    {
        get
        {
            lock (_sync)
                return _queue.Count != 0;
        }
    }

    /// <summary>Counts one commit round of a batch or of a single write.</summary>
    /// <param name="entries">The number of writes the round carries.</param>
    internal void CountRound(int entries)
    {
        _ = Interlocked.Increment(ref _commitRounds);
        _ = Interlocked.Add(ref _committedEntries, entries);
    }

    /// <summary>Adds a request: it leads when no leader exists, otherwise it queues.</summary>
    /// <param name="request">The request.</param>
    /// <returns><see langword="true" /> when the request leads and is not queued.</returns>
    internal bool Enter(ReplicaCommitRequestBase request)
    {
        lock (_sync)
        {
            if (!_combining)
            {
                _combining = true;
                request.BeginLeading();
                return true;
            }

            request.QueueNode = _queue.AddLast(request);
            return false;
        }
    }

    /// <summary>Ends the leadership: the first queued request that is not canceled leads next, or no one leads.</summary>
    /// <remarks>The promotion wakes its caller, which takes the commit gate in its own call; the flag stays set until that leader hands over.</remarks>
    internal void HandOver()
    {
        lock (_sync)
        {
            while (_queue.Count > 0)
            {
                if (RemoveFirstLocked().TryPromote())
                    return;
            }

            _combining = false;
        }
    }

    /// <summary>Reads the first queued request that is not canceled, dropping the canceled ones before it.</summary>
    /// <returns>The head, or <see langword="null" /> when the queue holds no live request.</returns>
    /// <remarks>The head stays queued until <see cref="RemoveHead" />.</remarks>
    internal ReplicaCommitRequestBase? PeekLive()
    {
        lock (_sync)
        {
            while (_queue.Count > 0)
            {
                var head = _queue.First!.Value;
                if (!head.IsCanceled())
                    return head;

                _ = RemoveFirstLocked();
            }

            return null;
        }
    }

    /// <summary>Reads the number of commit rounds and the number of writes they carried; a round is one batch or one single commit.</summary>
    /// <returns>The totals.</returns>
    /// <remarks>Written under the commit gate; read cross-thread by diagnostics.</remarks>
    internal (long Rounds, long Entries) ReadRoundTotals() => (Interlocked.Read(ref _commitRounds), Interlocked.Read(ref _committedEntries));

    /// <summary>Unlinks a canceled request without waiting for the current batch.</summary>
    /// <param name="request">The request whose caller finished waiting.</param>
    internal void RemoveCanceled(ReplicaCommitRequestBase request)
    {
        lock (_sync)
        {
            if (!request.IsCanceled() || request.QueueNode is not { } node || node.List != _queue)
                return;

            _queue.Remove(node);
            request.QueueNode = null;
        }
    }

    /// <summary>Removes the head, which the leader took into its batch.</summary>
    /// <param name="expected">The request the leader took.</param>
    /// <remarks>Nothing is removed when the head is another request or the queue is empty: a disposal may have taken the queued requests meanwhile.</remarks>
    internal void RemoveHead(ReplicaCommitRequestBase expected)
    {
        lock (_sync)
        {
            if (_queue.First is { } first && ReferenceEquals(first.Value, expected))
                _ = RemoveFirstLocked();
        }
    }

    /// <summary>Hands a request the leader took but cannot batch back to the head of the queue.</summary>
    /// <param name="request">The request, which the leader took from the head.</param>
    /// <returns>
    /// <see langword="true" /> when the request is still the head and is queued again; <see langword="false" /> when a disposal took it from the queue meanwhile, so the
    /// caller decides it.
    /// </returns>
    internal bool Restore(ReplicaCommitRequestBase request)
    {
        lock (_sync)
        {
            if (_queue.First == null || !ReferenceEquals(_queue.First.Value, request))
                return false;

            request.Release();
            return true;
        }
    }

    /// <summary>Takes every queued request that is not canceled, for a leader that found the group disposed, and clears the leadership.</summary>
    /// <returns>The taken requests, in arrival order.</returns>
    /// <remarks>A request a leader already took is dropped from the queue without being returned: that leader decides it.</remarks>
    internal List<ReplicaCommitRequestBase> TakeAll()
    {
        lock (_sync)
        {
            var taken = new List<ReplicaCommitRequestBase>(_queue.Count);
            while (_queue.Count > 0)
            {
                var head = RemoveFirstLocked();
                if (head.TryTake())
                    taken.Add(head);
            }

            _combining = false;
            return taken;
        }
    }

    private ReplicaCommitRequestBase RemoveFirstLocked()
    {
        var request = _queue.First!.Value;
        _queue.RemoveFirst();
        request.QueueNode = null;
        return request;
    }
}
