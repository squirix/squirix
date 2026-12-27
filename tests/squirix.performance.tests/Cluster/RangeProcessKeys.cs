extern alias Sdk;

using System;
using System.Globalization;
using RangePartitioner = Sdk::Squirix.Transport.Wire.Primitives.RangePartitioner;

namespace Squirix.PerformanceTests.Cluster;

/// <summary>Finds keys strictly inside the same retained or transferred child for every RF3–RF5 fixture.</summary>
internal static class RangeProcessKeys
{
    internal static string Middle(string prefix) => Find(prefix, 16);

    /// <summary>Selects the transferred tail, which exceeds 1/32 of the space even at RF5.</summary>
    /// <param name="prefix">Key prefix.</param>
    /// <returns>A transferred key.</returns>
    internal static string Moving(string prefix) => Find(prefix, 31);

    internal static string Retained(string prefix) => Find(prefix, 0);

    /// <summary>Selects the retained left child of the final founder at RF3 and RF5.</summary>
    /// <param name="prefix">Key prefix.</param>
    /// <returns>A retained key.</returns>
    internal static string Source(string prefix) => Find(prefix, 26);

    private static string Find(string prefix, ulong bucket)
    {
        for (var i = 0; i < 65536; i++)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
            var hash = RangePartitioner.Hash(key);
            if (hash >> 59 == bucket)
                return key;
        }

        throw new InvalidOperationException("No key found inside the requested expansion child.");
    }
}
