using System;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.TestKit;

/// <summary>Use the catalog founder boundaries for isolated transport tests without a running catalog.</summary>
[Immutable]
internal sealed class FixtureRangeLocator : INodeLocator
{
    private readonly UInt128[] _ends;
    private readonly string[] _owners;

    internal FixtureRangeLocator(ReadOnlySpan<string> owners)
    {
        _owners = DistinctNodeIds.InInsertionOrder(owners);
        if (_owners.Length is 0 or > 256)
            throw new ArgumentException("Expected between one and 256 founder groups.", nameof(owners));

        Array.Sort(_owners, StringComparer.Ordinal);
        _ends = new UInt128[_owners.Length];
        for (var i = 0; i < _ends.Length; i++)
            _ends[i] = RangeInitialPlacement.Route(Guid.Empty, Guid.Empty, i, _ends.Length).End;
    }

    /// <inheritdoc />
    public string GetOwner(string cacheName, string key)
    {
        var hash = RangePartitioner.Hash(key);
        var low = 0;
        var high = _ends.Length - 1;
        while (low < high)
        {
            var middle = low + ((high - low) / 2);
            if (hash < _ends[middle])
                high = middle;
            else
                low = middle + 1;
        }

        return _owners[low];
    }
}
