using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.App;

/// <summary>Serializes policy choices only when pending occupancy makes selection unsafe.</summary>
[Mutable]
internal sealed class CapacityReservations
{
    private readonly KeyedAsyncLock<string> _selection = new();
    private readonly Dictionary<string, Pending> _pending = new(0, StringComparer.Ordinal);
    private readonly Lock _sync = new();

    private HashSet<CacheKey>? _quarantined;

    internal KeyedAsyncLock<CacheKey> Domains { get; } = new();

    internal void Quarantine(CacheKey key, CacheKey? victim)
    {
        // The WAL failure latch prevents all subsequent takes. Keep ambiguous reads
        // closed after releasing waiters until recovery constructs a new executor.
        lock (_sync)
        {
            _quarantined ??= [];
            _ = _quarantined.Add(key);
            if (victim is { } other)
                _ = _quarantined.Add(other);
        }
    }

    internal void CheckReadable(CacheKey key)
    {
        if (Volatile.Read(ref _quarantined) == null)
            return;
        lock (_sync)
        {
            if (_quarantined!.Contains(key))
                throw new InvalidOperationException("A failed durable mutation requires recovery before reading this key.");
        }
    }

    internal async ValueTask AcquireAsync(CacheKey key, CapacityClaim claim, CancellationToken token)
    {
        ThrowIfQuarantined();

        // The executor holds the target FIFO position even when we drop and reorder publication locks.
        claim.First = await Domains.LockAsync(key, token).ConfigureAwait(false);
        var policy = claim.Policy;
        var current = await policy.InspectCapacityAsync(key).ConfigureAwait(false);
        if (!current.Expiring && (current.Member != null || !claim.Insert))
            return;

        claim.First.Dispose();
        claim.First = default;
        claim.Selection = await _selection.LockAsync(key.Namespace, token).ConfigureAwait(false);
        await SelectAsync(key, claim, token).ConfigureAwait(false);
    }

    internal void ReturnSlot(string scope)
    {
        lock (_sync)
        {
            var pending = _pending[scope];
            if (--pending.Count == 0)
            {
                _ = _pending.Remove(scope);
                pending.Drained?.SetResult();
            }
        }
    }

    private void ThrowIfQuarantined()
    {
        if (Volatile.Read(ref _quarantined) != null)
            throw new InvalidOperationException("WAL recovery is required before admitting capacity mutations.");
    }

    private async ValueTask SelectAsync(CacheKey key, CapacityClaim claim, CancellationToken token)
    {
        var policy = claim.Policy;
        while (true)
        {
            ThrowIfQuarantined();

            // Sample pending first. An apply racing the live count can only overestimate occupancy.
            var count = PendingCount(key.Namespace);
            var current = await policy.InspectCapacityAsync(key).ConfigureAwait(false);
            var inserting = current.Member == null && claim.Insert;
            if (inserting && count > 0 && count >= current.Free)
            {
                await (Drain(key.Namespace)?.Task ?? Task.CompletedTask).WaitAsync(token).ConfigureAwait(false);
                continue;
            }

            var victim = inserting && current.Free <= 0 ? policy.SelectCapacityVictim(key) : null;
            if (await TryLockAsync(key, victim, current, claim, token).ConfigureAwait(false))
            {
                claim.Victim = victim;
                if (inserting && victim == null)
                {
                    ReserveSlot(key.Namespace);
                    claim.SlotOwner = this;
                    claim.Selection.Dispose();
                    claim.Selection = default;
                }

                // A deadline may free a slot during sync. Keep selection exclusive for
                // expiring members and evictions until the replacement is visible.
                return;
            }

            claim.Second.Dispose();
            claim.First.Dispose();
            claim.Second = default;
            claim.First = default;
        }
    }

    private async ValueTask<bool> TryLockAsync(
        CacheKey key,
        CacheKey? victim,
        (long? Member, long Version, bool Expiring, int Free) current,
        CapacityClaim claim,
        CancellationToken token)
    {
        var policy = claim.Policy;
        if (victim is { } other && other != key)
        {
            var prior = await policy.InspectCapacityAsync(other).ConfigureAwait(false);
            if (prior.Member == null)
                return false;

            var targetFirst = string.CompareOrdinal(key.Key, other.Key) < 0;
            claim.First = await Domains.LockAsync(targetFirst ? key : other, token).ConfigureAwait(false);
            claim.Second = await Domains.LockAsync(targetFirst ? other : key, token).ConfigureAwait(false);
            if (prior != await policy.InspectCapacityAsync(other).ConfigureAwait(false))
                return false;
        }
        else
        {
            claim.First = await Domains.LockAsync(key, token).ConfigureAwait(false);
        }

        return current == await policy.InspectCapacityAsync(key).ConfigureAwait(false);
    }

    private int PendingCount(string scope)
    {
        lock (_sync)
            return _pending.TryGetValue(scope, out var pending) ? pending.Count : 0;
    }

    private TaskCompletionSource? Drain(string scope)
    {
        lock (_sync)
        {
            if (!_pending.TryGetValue(scope, out var pending))
                return null;

            pending.Drained ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return pending.Drained;
        }
    }

    private void ReserveSlot(string scope)
    {
        lock (_sync)
        {
            if (!_pending.TryGetValue(scope, out var pending))
            {
                pending = new Pending();
                _pending.Add(scope, pending);
            }

            pending.Count++;
        }
    }

    [Mutable]
    private sealed class Pending
    {
        internal int Count { get; set; }

        internal TaskCompletionSource? Drained { get; set; }
    }
}
