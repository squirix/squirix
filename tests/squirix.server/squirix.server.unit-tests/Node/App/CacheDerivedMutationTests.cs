using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Unit tests for derived cache mutations on the server local cache surface.</summary>
[Immutable]
public sealed class CacheDerivedMutationTests : ServerUnitTestBase
{
    /// <summary>Ensures RequestCacheAdapter SetEntryAsync without expiration clears a previous TTL and tags instead of carrying them over.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ClientSetWithoutExpiryClearsTtl(CancellationToken cancellationToken)
    {
        var timeProvider = new FakeTimeProvider();
        var physical = new NodeCache<string>(timeProvider, new CacheEntrySizeEstimator<string>());
        var clientCache = new RequestCacheAdapter<string>(physical);
        var tags = new Dictionary<string, string>(StringComparer.Ordinal) { ["tenant"] = "a" }.ToFrozenDictionary(StringComparer.Ordinal);
        var expiring = new NodeCacheEntry<string>("old", expiration: TimeSpan.FromMinutes(10), tags: tags);
        await clientCache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey("orders", "k"), expiring, cancellationToken);

        await clientCache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey("orders", "k"), new NodeCacheEntry<string> { Value = "new" }, cancellationToken);
        timeProvider.Advance(TimeSpan.FromMinutes(11));

        var entry = await clientCache.GetEntryAsync(new CacheKey("orders", "k"), cancellationToken);
        _ = await Assert.That(entry).IsNotNull();
        _ = await Assert.That(entry!.Value).IsEqualTo("new");
        _ = await Assert.That(entry.ExpiresUtc).IsNull();
        _ = await Assert.That(entry.Tags).IsNull();
    }

    /// <summary>Ensures RequestCacheAdapter UpdateAsync preserves expiration through the adapter.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ClientUpdateAsyncPreservesExpiry(CancellationToken cancellationToken)
    {
        var timeProvider = new FakeTimeProvider();
        var physical = new NodeCache<string>(timeProvider, new CacheEntrySizeEstimator<string>());
        var clientCache = new RequestCacheAdapter<string>(physical);
        var expires = timeProvider.GetUtcNow().UtcDateTime.AddMinutes(10);
        await clientCache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey("orders", "k"), new NodeCacheEntry<string> { Value = "old", ExpiresUtc = expires }, cancellationToken);

        var updated = await clientCache.UpdateAsync(UnitMutationOpIds.Default, new CacheKey("orders", "k"), "new", cancellationToken);

        _ = await Assert.That(updated).IsTrue();
        var entry = await clientCache.GetEntryAsync(new CacheKey("orders", "k"), cancellationToken);
        _ = await Assert.That(entry).IsNotNull();
        _ = await Assert.That(entry.Value).IsEqualTo("new");
        _ = await Assert.That(entry.ExpiresUtc).IsEqualTo(expires);
    }

    /// <summary>Ensures UpdateAsync returns false for missing keys.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateAsyncReturnsFalseForMissingKey(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var updated = cache.Update(CacheKey.Default("missing"), "new", cancellationToken);
        _ = await Assert.That(updated).IsFalse();
    }

    /// <summary>Ensures UpdateAsync changes the value while preserving expiration.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UpdateKeepsExpiryOnNodeCacheAsync(CancellationToken cancellationToken)
    {
        var timeProvider = new FakeTimeProvider();
        var cache = new NodeCache<string>(timeProvider, new CacheEntrySizeEstimator<string>());
        var expires = timeProvider.GetUtcNow().UtcDateTime.AddMinutes(5);
        cache.Set(CacheKey.Default("k"), new NodeCacheEntry<string> { Value = "old", ExpiresUtc = expires }, cancellationToken);

        var updated = cache.Update(CacheKey.Default("k"), "new", cancellationToken);

        _ = await Assert.That(updated).IsTrue();
        var entry = cache.GetEntry(CacheKey.Default("k"), cancellationToken);
        _ = await Assert.That(entry).IsNotNull();
        _ = await Assert.That(entry.Value).IsEqualTo("new");
        _ = await Assert.That(entry.ExpiresUtc).IsEqualTo(expires);
    }
}
