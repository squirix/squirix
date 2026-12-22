using System;
using System.Globalization;
using Squirix.Transport.Wire;

namespace Squirix.E2ETests.Cluster;

/// <summary>Finds keys strictly inside the same retained or transferred child for every RF3–RF5 fixture.</summary>
internal static class RangeProcessKeys
{
    // One founder per voter. Even at RF5 the transferred tail exceeds 1/32
    // of the hash space and the retained head exceeds 1/8.
    internal static string Moving(string prefix) => Find(prefix, 31);

    internal static string Middle(string prefix) => Find(prefix, 16);

    internal static string Retained(string prefix) => Find(prefix, 0);

    // Bucket 26 is in the retained left child of the final founder for both RF3 and RF5.
    internal static string Source(string prefix) => Find(prefix, 26);

    private static string Find(string prefix, ulong bucket)
    {
        for (int i = 0; i < 65536; i++)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"{prefix}-{i}");
            var hash = RangePartitioner.Hash(key);
            if ((hash >> 59) == bucket)
                return key;
        }

        throw new InvalidOperationException("No key found inside the requested expansion child.");
    }
}
