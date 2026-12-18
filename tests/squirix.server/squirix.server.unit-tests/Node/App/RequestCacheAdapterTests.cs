using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Tests the adapter from cache name and key to the physical cache.</summary>
[Immutable]
public sealed class RequestCacheAdapterTests : ServerUnitTestBase
{
    private const string CacheName = "orders";
    private const string Key = "item";

    /// <summary>A value hit through the adapter returns the value stored under the cache name and key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ValueHitReturnsStoredValue(CancellationToken cancellationToken)
    {
        var physical = new NodeCache<string>(TimeProvider.System, new CacheEntrySizeEstimator<string>());
        var cache = new RequestCacheAdapter<string>(physical);
        await cache.SetEntryAsync("op", new CacheKey(CacheName, Key), new NodeCacheEntry<string>("v"), cancellationToken);

        _ = await Assert.That(await cache.GetValueAsync(new CacheKey(CacheName, Key), cancellationToken)).IsEqualTo(new NodeCacheValueResult<string>(true, "v"));
    }
}
