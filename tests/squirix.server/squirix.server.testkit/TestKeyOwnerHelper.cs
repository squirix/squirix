using System;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster;

namespace Squirix.Server.TestKit;

/// <summary>Key ownership helper mirroring the initial range map for multi-node tests.</summary>
[Immutable]
public sealed class TestKeyOwnerHelper
{
    /// <summary>Shared partition for smoke tests that label peers <c language="csharp">A</c> and <c language="csharp">B</c>.</summary>
    public static readonly TestKeyOwnerHelper SmokeTwoNode = new(["A", "B"]);

    /// <summary>Shared partition for the default two-node topology (<c language="csharp">node-a</c>, <c language="csharp">node-b</c>).</summary>
    public static readonly TestKeyOwnerHelper TwoNode = new(["node-a", "node-b"]);

    private readonly FixtureRangeLocator _partition;

    /// <summary>Initializes a new instance of the <see cref="TestKeyOwnerHelper" /> class.</summary>
    /// <param name="nodeIds">Node identifiers participating in the partition.</param>
    public TestKeyOwnerHelper(ReadOnlySpan<string> nodeIds)
    {
        _partition = new FixtureRangeLocator(nodeIds);
    }

    /// <summary>Returns a cache key owned by <paramref name="ownerId" />.</summary>
    /// <param name="cacheName">Cache name used for routing.</param>
    /// <param name="ownerId">Expected owning node identifier.</param>
    /// <param name="prefix">Key prefix used while searching.</param>
    /// <param name="maxAttempts">Maximum number of candidate keys to probe.</param>
    /// <returns>A key routed to <paramref name="ownerId" />.</returns>
    /// <exception cref="InvalidOperationException">Thrown when no matching key is found within the search budget.</exception>
    public string FindKeyOwnedBy(string cacheName, string ownerId, string prefix, int maxAttempts = 200_000)
    {
        for (var i = 0; i < maxAttempts; i++)
        {
            var candidate = NodeInvariantIndexStrings.FormatPrefixed(prefix, i);
            if (string.Equals(_partition.GetOwner(cacheName, candidate), ownerId, StringComparison.Ordinal))
                return candidate;
        }

        throw new InvalidOperationException("Unable to find a key owned by the requested node.");
    }

    /// <summary>Builds distinct benchmark keys for a single range owner.</summary>
    /// <param name="cacheName">Name of the cache.</param>
    /// <param name="ownerId">Expected range owner.</param>
    /// <param name="count">Number of keys.</param>
    /// <param name="prefix">Candidate key prefix.</param>
    /// <returns>Distinct keys owned by the requested node.</returns>
    /// <exception cref="InvalidOperationException">The search budget was exhausted.</exception>
    public string[] FindKeysOwnedBy(string cacheName, string ownerId, int count, string prefix)
    {
        var keys = new string[count];
        var found = 0;
        for (var i = 0; i < 200_000 && found < count; i++)
        {
            var candidate = NodeInvariantIndexStrings.FormatPrefixed(prefix, i);
            if (string.Equals(_partition.GetOwner(cacheName, candidate), ownerId, StringComparison.Ordinal))
                keys[found++] = candidate;
        }

        return found == count ? keys : throw new InvalidOperationException("Unable to find enough benchmark keys owned by the requested node.");
    }
}
