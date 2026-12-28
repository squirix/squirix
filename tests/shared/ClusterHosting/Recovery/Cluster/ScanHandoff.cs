extern alias Sdk;

using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Sdk::Squirix.Transport;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Enumerates one namespace through the public SDK and retains its cursor across a live ownership change.</summary>
internal sealed class ScanHandoff
{
    private readonly CacheSdk.ICache<long> _cache;
    private readonly string _cursor;

    private ScanHandoff(CacheSdk.ICache<long> cache, string cursor)
    {
        _cache = cache;
        _cursor = cursor;
    }

    internal static async Task<ScanHandoff> CreateAsync(ISquirixClient client, (string Moving, string Stationary) keys, CancellationToken token)
    {
        var cache = await client.GetCacheAsync<long>("scan-handoff", token);
        var other = await client.GetCacheAsync<long>("scan-other", token);
        await cache.SetAsync(keys.Moving, 1, cancellationToken: token);
        await cache.SetAsync(keys.Stationary, 2, cancellationToken: token);

        // Cover three distinct founders at RF3 and RF5. Two names also exist in the preserved namespace.
        await other.SetAsync(keys.Stationary, 3, cancellationToken: token);
        await other.SetAsync(RangeProcessKeys.Middle("scan-other"), 4, cancellationToken: token);
        await other.SetAsync(keys.Moving, 5, cancellationToken: token);

        var first = await cache.ScanAsync(1, cancellationToken: token);
        _ = await Assert.That(first.Keys.Length).IsEqualTo(1);
        var bookmark = await Assert.That(first.NextCursor).IsNotNull();
        _ = await NodeAsyncAssert.ThrowsAsync<ArgumentException, CacheSdk.CacheScanPage>(
            new ValueTask<CacheSdk.CacheScanPage>(other.ScanAsync(1, bookmark, token)),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);

        var all = ImmutableArray.CreateBuilder<string>(2);
        all.AddRange(first.Keys);
        var cursor = bookmark;
        for (var i = 0; i < 4 && cursor != null; i++)
        {
            var page = await cache.ScanAsync(1, cursor, token);
            all.AddRange(page.Keys);
            cursor = page.NextCursor;
        }

        _ = await Assert.That(cursor).IsNull();
        _ = await Assert.That(all.Count).IsEqualTo(2);
        _ = await Assert.That(all.Contains(keys.Moving)).IsTrue();
        _ = await Assert.That(all.Contains(keys.Stationary)).IsTrue();
        await VerifyClearAsync(other, cache, keys, token);
        return new ScanHandoff(cache, bookmark);
    }

    internal async Task VerifyStaleAsync(CancellationToken token)
    {
        var failure = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException, CacheSdk.CacheScanPage>(
            new ValueTask<CacheSdk.CacheScanPage>(_cache.ScanAsync(1, _cursor, token)),
            TimeSpan.FromSeconds(15),
            TimeProvider.System,
            token);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
    }

    private static async Task VerifyClearAsync(CacheSdk.ICache<long> cleared, CacheSdk.ICache<long> preserved, (string Moving, string Stationary) keys, CancellationToken token)
    {
        var groups = await cleared.ClearAsync(token);
        var changed = 0;
        foreach (var group in groups)
        {
            _ = await Assert.That(group.Succeeded).IsTrue();
            _ = await Assert.That(group.RemovedCount is 0 or 1).IsTrue();
            if (group.RemovedCount == 1)
                changed++;
        }

        _ = await Assert.That(changed).IsEqualTo(3);
        _ = await Assert.That((await cleared.ScanAsync(8, cancellationToken: token)).Keys).IsEmpty();
        _ = await Assert.That((await preserved.GetValueAsync(keys.Moving, token)).Value).IsEqualTo(1L);
        _ = await Assert.That((await preserved.GetValueAsync(keys.Stationary, token)).Value).IsEqualTo(2L);
    }
}
