using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>Checks observable handoff inventory against an independent map of applied effects.</summary>
/// <remarks>The test schedule supplies slot assignments independently. The server only supplies the observations.</remarks>
public sealed class SlotInventoryTrace
{
    private readonly Dictionary<(int Slot, string Namespace, string Key), SlotInventoryTraceEntry> _expected = [];

    /// <summary>Applies an expected committed upsert to the model.</summary>
    /// <param name="row">The expected key and value metadata.</param>
    public void Apply(SlotInventoryTraceEntry row)
    {
        ArgumentNullException.ThrowIfNull(row);
        _expected[(row.Slot, row.Namespace, row.Key)] = row;
    }

    /// <summary>Applies an expected committed removal to the model.</summary>
    /// <param name="slot">The expected slot.</param>
    /// <param name="scope">The cache namespace.</param>
    /// <param name="key">The original key.</param>
    public void Remove(int slot, string scope, string key) => _ = _expected.Remove((slot, scope, key));

    /// <summary>Checks an observed image against the model at this transition.</summary>
    /// <param name="slot">The selected slot.</param>
    /// <param name="observed">The exact records emitted by the server.</param>
    /// <returns>Whether every expected record occurs once and has matching metadata.</returns>
    public bool Accepts(int slot, IReadOnlyList<SlotInventoryTraceEntry> observed)
    {
        ArgumentNullException.ThrowIfNull(observed);
        var seen = new HashSet<(int Slot, string Namespace, string Key)>();
        for (var index = 0; index < observed.Count; index++)
        {
            var actual = observed[index];
            var key = (actual.Slot, actual.Namespace, actual.Key);
            if (actual.Slot != slot || !seen.Add(key) || !_expected.TryGetValue(key, out var expected) || actual != expected)
                return false;
        }

        foreach (var key in _expected.Keys)
        {
            if (key.Slot == slot && !seen.Contains(key))
                return false;
        }

        return true;
    }
}
