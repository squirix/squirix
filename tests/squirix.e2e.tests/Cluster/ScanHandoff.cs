using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Server.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Enumerates one namespace through the public SDK and retains its cursor across a live ownership change.</summary>
internal sealed class ScanHandoff
{
    private readonly ICache<long> _cache;
    private readonly string _cursor;

    private ScanHandoff(ICache<long> cache, string cursor)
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
        await other.SetAsync("other-namespace-only", 3, cancellationToken: token);

        var first = await cache.ScanAsync(1, cancellationToken: token);
        _ = await Assert.That(first.Keys.Length).IsEqualTo(1);
        _ = await Assert.That(first.NextCursor).IsNotNull();
        var bookmark = first.NextCursor!;
        _ = await NodeAsyncAssert.ThrowsAsync<ArgumentException, CacheScanPage>(
            new(other.ScanAsync(1, bookmark, token)), TimeSpan.FromSeconds(5), TimeProvider.System, token);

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
        return new ScanHandoff(cache, bookmark);
    }

    internal async Task VerifyStaleAsync(CancellationToken token)
    {
        var failure = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException, CacheScanPage>(
            new(_cache.ScanAsync(1, _cursor, token)), TimeSpan.FromSeconds(15), TimeProvider.System, token);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
    }
}
