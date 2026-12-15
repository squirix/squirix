using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

public sealed partial class SlotRangeTrace
{
    private readonly Dictionary<(int Slot, string Cache, string Key), string> _values = [];
    private readonly Dictionary<int, ulong> _frozen = [];

    internal SlotRangeObservation Current(int slot) => _slots[slot];

    internal bool Freeze(int slot, ulong attempt) =>
        attempt != 0 && _slots[slot].Attempt == attempt && _frozen.TryAdd(slot, attempt);

    /// <summary>Checks stable full-slot barriers. A decision alone cannot authorize target access.</summary>
    /// <param name="operation">The completed client observation.</param>
    /// <returns>Whether the authority and result match the model.</returns>
    internal bool AcceptClient(SlotClientOperation operation)
    {
        if (!_slots.TryGetValue(operation.Slot, out var current) || operation.Attempt != current.Attempt)
            return false;

        var fenced = _frozen.ContainsKey(operation.Slot);
        if (fenced || current.Owner != operation.Group || current.Epoch != operation.Epoch)
            return string.Equals(operation.Result, "refused", StringComparison.Ordinal);

        var identity = (operation.Slot, operation.Cache, operation.Key);
        var exists = _values.TryGetValue(identity, out var previous);
        switch (operation.Command)
        {
            case "GET":
                return exists
                    ? string.Equals(operation.Result, "value", StringComparison.Ordinal) && string.Equals(previous, operation.Value, StringComparison.Ordinal)
                    : string.Equals(operation.Result, "miss", StringComparison.Ordinal) && operation.Value == null;
            case "ADD" when exists:
                return string.Equals(operation.Result, "exists", StringComparison.Ordinal);
            case "ADD":
            case "SET":
                if (!string.Equals(operation.Result, "ack", StringComparison.Ordinal) || operation.Value == null)
                    return false;

                _values[identity] = operation.Value;
                return true;
            default:
                return false;
        }
    }
}
