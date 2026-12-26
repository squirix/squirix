using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>Checks the catalog projection for a bounded contiguous reservation and its per-slot progress.</summary>
public sealed partial class SlotRangeTrace
{
    private readonly Dictionary<int, Guid> _destinations = [];
    private readonly Dictionary<int, SlotRangeObservation> _slots = [];

    /// <summary>Initializes a new instance of the <see cref="SlotRangeTrace" /> class from a committed map.</summary>
    /// <param name="initial">The slots under observation before any reservation.</param>
    public SlotRangeTrace(IEnumerable<SlotRangeObservation> initial)
    {
        ArgumentNullException.ThrowIfNull(initial);
        foreach (var slot in initial)
            _slots.Add(slot.Slot, slot);
    }

    /// <summary>Checks that the serving map and unfinished work match at this boundary.</summary>
    /// <param name="observed">Server observations for every modeled slot.</param>
    /// <returns>Whether the observations agree with the model.</returns>
    public bool Accepts(IReadOnlyList<SlotRangeObservation> observed)
    {
        ArgumentNullException.ThrowIfNull(observed);
        if (observed.Count != _slots.Count)
            return false;

        var seen = new HashSet<int>();
        for (var i = 0; i < observed.Count; i++)
        {
            var entry = observed[i];
            if (!seen.Add(entry.Slot) || !_slots.TryGetValue(entry.Slot, out var expected) || entry != expected)
                return false;
        }

        return true;
    }

    /// <summary>Models opening the next interval for the first unfinished child.</summary>
    /// <param name="slot">Selected slot.</param>
    /// <param name="claim">Expected reservation.</param>
    /// <param name="cursor">Expected cursor revision.</param>
    /// <param name="attempt">The new interval's committed position.</param>
    /// <returns>Whether the slot could start the interval.</returns>
    public bool Begin(int slot, ulong claim, ulong cursor, ulong attempt)
    {
        var current = _slots[slot];
        if (claim == 0 || current.Claim != claim || current.Cursor != cursor || current.Attempt != 0)
            return false;

        _slots[slot] = current with { Attempt = attempt };
        return true;
    }

    /// <summary>Models a ready interval whose commit decision has entered the catalog.</summary>
    /// <param name="slot">Selected slot.</param>
    /// <param name="claim">Expected reservation.</param>
    /// <param name="attempt">Expected interval identity.</param>
    /// <returns>Whether the selected interval accepted the decision.</returns>
    public bool Decide(int slot, ulong claim, ulong attempt)
    {
        var current = _slots[slot];
        if (attempt == 0 || current.Claim != claim || current.Attempt != attempt || current.Decided)
            return false;

        _slots[slot] = current with { Decided = true };
        return true;
    }

    /// <summary>Models observation of the exact target activation.</summary>
    /// <param name="slot">Selected slot.</param>
    /// <param name="claim">Expected reservation.</param>
    /// <param name="attempt">Expected interval identity.</param>
    /// <param name="revision">Catalog revision of the observation.</param>
    /// <param name="final">Whether the slot's final interval was activated.</param>
    /// <returns>Whether the observation advanced the slot.</returns>
    public bool Publish(int slot, ulong claim, ulong attempt, ulong revision, bool final)
    {
        var current = _slots[slot];
        if (!current.Decided || current.Claim != claim || current.Attempt != attempt)
            return false;

        _ = _frozen.Remove(slot);
        _slots[slot] = final
            ? new SlotRangeObservation(slot, _destinations[slot], current.Epoch + 1, 0, 0, 0, false)
            : current with { Cursor = revision, Attempt = 0, Decided = false };
        if (final)
            _ = _destinations.Remove(slot);

        return true;
    }

    /// <summary>Models a compare-and-reserve of the entire range.</summary>
    /// <param name="start">First included slot.</param>
    /// <param name="end">First excluded slot.</param>
    /// <param name="source">Expected current owner.</param>
    /// <param name="target">Requested destination.</param>
    /// <param name="epoch">Expected owner epoch for each slot.</param>
    /// <param name="claim">Catalog position of the reservation.</param>
    /// <returns>Whether the model accepted the reservation.</returns>
    public bool Reserve(int start, int end, Guid source, Guid target, ulong epoch, ulong claim)
    {
        if (start >= end || source == target || claim == 0)
            return false;

        // A new range cannot use either participant of an unfinished reservation.
        foreach (var (slot, destination) in _destinations)
        {
            var owner = _slots[slot].Owner;
            if (owner == source || owner == target || destination == source || destination == target)
                return false;
        }

        return ReserveRange(start, end, source, target, epoch, claim);
    }

    /// <summary>Reserve disjoint range ordinals even when another range shares the same participant groups.</summary>
    /// <param name="start">First included slot.</param>
    /// <param name="end">First excluded slot.</param>
    /// <param name="source">Expected current owner.</param>
    /// <param name="target">Requested destination.</param>
    /// <param name="epoch">Expected owner epoch for each slot.</param>
    /// <param name="claim">Catalog position of the reservation.</param>
    /// <returns>Whether the model accepted the reservation.</returns>
    public bool ReserveRange(int start, int end, Guid source, Guid target, ulong epoch, ulong claim)
    {
        if (start >= end || source == target || source == Guid.Empty || target == Guid.Empty || claim == 0)
            return false;

        for (var slot = start; slot < end; slot++)
        {
            if (!_slots.TryGetValue(slot, out var current) || current.Owner != source || current.Epoch != epoch || current.Claim != 0)
                return false;
        }

        for (var slot = start; slot < end; slot++)
        {
            _slots[slot] = _slots[slot] with { Claim = claim };
            _destinations.Add(slot, target);
        }

        return true;
    }
}
