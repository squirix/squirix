extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Checks the same public operations on standalone and range-backed cache handles.</summary>
internal static class NativeOperationProbe
{
    internal static async Task VerifyAsync(CacheSdk.ICache<string> cache, bool dynamicCluster, CancellationToken token)
    {
        var key = RangeProcessKeys.Moving("literal{a}:π");
        var other = RangeProcessKeys.Moving("literal{a}:β");
        _ = await Assert.That((await cache.GetExpirationAsync(key, token)).Found).IsFalse();
        _ = await Assert.That(await cache.UpdateAsync(key, "missing", token)).IsFalse();
        await cache.AddAsync(key, "one", cancellationToken: token);
        _ = await Assert.That(await cache.TryAddAsync(key, "duplicate", cancellationToken: token)).IsFalse();
        Exception? failure = null;
        try
        {
            await cache.AddAsync(key, "duplicate", cancellationToken: token);
        }
        catch (CacheSdk.CacheConflictException error)
        {
            failure = error;
        }

        _ = await Assert.That(failure).IsTypeOf<CacheSdk.CacheConflictException>();
        var first = await cache.GetEntryAsync(key, token);
        _ = await Assert.That(first.Found).IsTrue();
        _ = await Assert.That(first.Entry!.Value).IsEqualTo("one");
        _ = await Assert.That(await cache.TouchAsync(key, TimeSpan.FromMinutes(5), token)).IsTrue();
        _ = await Assert.That(await cache.UpdateAsync(key, "two", token)).IsTrue();
        var expiry = await cache.GetExpirationAsync(key, token);
        _ = await Assert.That(expiry is { Found: true, HasExpiration: true } && expiry.Expiration > TimeSpan.Zero).IsTrue();
        _ = await Assert.That(await cache.TouchAsync(key, DateTimeOffset.UtcNow.AddMinutes(10), token)).IsTrue();
        _ = await Assert.That((await cache.GetExpirationAsync(key, token)).Expiration > expiry.Expiration).IsTrue();
        _ = await Assert.That(await cache.RemoveExpirationAsync(key, token)).IsTrue();
        _ = await Assert.That(await cache.RemoveExpirationAsync(key, token)).IsFalse();
        var persistent = await cache.GetExpirationAsync(key, token);
        _ = await Assert.That((persistent.Found, persistent.HasExpiration)).IsEqualTo((true, false));
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("two");
        if (dynamicCluster)
        {
            var version = await Assert.That((await cache.GetEntryAsync(key, token)).VersionToken).IsNotNull();
            _ = await Assert.That(await cache.TryUpdateAsync(key, "three", version, token)).IsTrue();
            _ = await Assert.That(await cache.TryUpdateAsync(key, "stale", version, token)).IsFalse();
            _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo("three");
        }

        _ = await Assert.That(await cache.RemoveAsync(key, token)).IsTrue();
        _ = await Assert.That(await cache.RemoveAsync(key, token)).IsFalse();
        var created = await cache.GetOrAddAsync(key, static (_, _) => Task.FromResult<string?>("created"), cancellationToken: token);
        _ = await Assert.That(created.Value).IsEqualTo("created");
        var read = await cache.GetOrAddAsync(key, static (_, _) => Task.FromResult<string?>("not-used"), cancellationToken: token);
        _ = await Assert.That(read.Value).IsEqualTo("created");
        await VerifyBatchAsync(cache, dynamicCluster, key, other, token);
    }

    private static async Task VerifyBatchAsync(CacheSdk.ICache<string> cache, bool dynamicCluster, string key, string other, CancellationToken token)
    {
        var writes = await cache.SetManyAsync([new KeyValuePair<string, string?>(key, "left"), new KeyValuePair<string, string?>(other, "right")], cancellationToken: token);
        _ = await Assert.That(writes.Count).IsEqualTo(2);
        foreach (var write in writes)
            _ = await Assert.That(write.Error == null && write.Result).IsTrue();
        var reads = await cache.GetManyAsync([other, key, other], token);
        _ = await Assert.That(reads.Count).IsEqualTo(3);
        for (var i = 0; i < reads.Count; i++)
        {
            _ = await Assert.That(reads[i].Error).IsNull();
            _ = await Assert.That(reads[i].Result.Value).IsEqualTo(i == 1 ? "left" : "right");
        }

        if (!dynamicCluster)
            return;

        _ = await Assert.That(await cache.RemoveManyAtomicAsync([key, other], token)).IsEqualTo(2);
        _ = await Assert.That((await cache.GetValueAsync(other, token)).Found).IsFalse();
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Found).IsFalse();
        await cache.SetAsync(key, "clear-me", cancellationToken: token);
        var page = await cache.ScanAsync(10, cancellationToken: token);
        var found = false;
        foreach (var candidate in page.Keys)
        {
            if (string.Equals(candidate, key, StringComparison.Ordinal))
            {
                found = true;
                break;
            }
        }

        _ = await Assert.That(found).IsTrue();
        long removed = 0;
        foreach (var group in await cache.ClearAsync(token))
        {
            _ = await Assert.That(group.Error).IsNull();
            removed += group.RemovedCount;
        }

        _ = await Assert.That(removed).IsEqualTo(1L);
        _ = await Assert.That((await cache.GetValueAsync(key, token)).Found).IsFalse();
    }
}
