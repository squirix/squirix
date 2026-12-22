using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>Checks observable handoff inventory against an independent map of applied effects.</summary>
/// <remarks>The test schedule supplies hashes independently. The server only supplies the observations.</remarks>
public sealed class RangeInventoryTrace
{
    private readonly Dictionary<(ulong Hash, string Namespace, string Key), RangeInventoryTraceEntry> _expected = [];

    /// <summary>Applies an expected committed upsert to the model.</summary>
    /// <param name="row">The expected key and value metadata.</param>
    public void Apply(RangeInventoryTraceEntry row)
    {
        ArgumentNullException.ThrowIfNull(row);
        _expected[(row.Hash, row.Namespace, row.Key)] = row;
    }

    /// <summary>Applies an expected committed removal to the model.</summary>
    /// <param name="hash">The expected hash.</param>
    /// <param name="scope">The cache namespace.</param>
    /// <param name="key">The original key.</param>
    public void Remove(ulong hash, string scope, string key) => _ = _expected.Remove((hash, scope, key));

    /// <summary>Checks an observed image against the model at this transition.</summary>
    /// <param name="start">Inclusive lower bound.</param>
    /// <param name="end">Exclusive upper bound.</param>
    /// <param name="observed">The exact records emitted by the server.</param>
    /// <returns>Whether every expected record occurs once and has matching metadata.</returns>
    public bool Accepts(ulong start, UInt128 end, IReadOnlyList<RangeInventoryTraceEntry> observed)
    {
        ArgumentNullException.ThrowIfNull(observed);
        if (end <= start || end > (UInt128)ulong.MaxValue + 1)
            return false;

        var seen = new HashSet<(ulong Hash, string Namespace, string Key)>();
        for (var index = 0; index < observed.Count; index++)
        {
            var actual = observed[index];
            var key = (actual.Hash, actual.Namespace, actual.Key);
            if (actual.Hash < start || actual.Hash >= end || !seen.Add(key) || !_expected.TryGetValue(key, out var expected) || actual != expected)
                return false;
        }

        foreach (var key in _expected.Keys)
        {
            if (key.Hash >= start && key.Hash < end && !seen.Contains(key))
                return false;
        }

        return true;
    }
}
