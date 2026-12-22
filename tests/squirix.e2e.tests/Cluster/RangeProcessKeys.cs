using System;
using System.Globalization;
using Squirix.Transport.Wire;

namespace Squirix.E2ETests.Cluster;

/// <summary>Finds keys strictly inside the same retained or transferred child for every RF3–RF5 fixture.</summary>
internal static class RangeProcessKeys
{
    // One founder per voter. Even at RF5 the transferred tail exceeds 1/32
    // of the hash space and the retained head exceeds 1/8.
    internal static string Moving(string prefix) => Find(prefix, true);

    internal static string Retained(string prefix) => Find(prefix, false);

    private static string Find(string prefix, bool moving)
    {
        for (int i = 0; i < 65536; i++)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
            var hash = RangePartitioner.Hash(key);
            if (moving ? (hash >> 59) == 31 : (hash >> 61) == 0)
                return key;
        }

        throw new InvalidOperationException("No key found inside the requested expansion child.");
    }
}
