using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Tracks a logical version in each of two namespaces through the same physical slot transfer.</summary>
internal sealed class VersionedHandoff
{
    private readonly string _key;
    private readonly (ICache<long> Cache, long Value, string Version) _first;
    private readonly (ICache<long> Cache, long Value, string Version) _second;

    private VersionedHandoff(string key, (ICache<long> Cache, long Value, string Version) first, (ICache<long> Cache, long Value, string Version) second)
    {
        _key = key;
        _first = first;
        _second = second;
    }

    internal static async Task<VersionedHandoff> CreateAsync(ISquirixClient client, string key, CancellationToken token)
    {
        var first = await SeedAsync(await client.GetCacheAsync<long>("versioned-first", token), key, 70, token);
        var second = await SeedAsync(await client.GetCacheAsync<long>("versioned-second", token), key, 110, token);
        _ = await Assert.That(first.Version).IsNotEqualTo(second.Version);
        return new VersionedHandoff(key, first, second);
    }

    internal async Task VerifyUnchangedAsync(CancellationToken token)
    {
        await VerifyOneAsync(_first, token);
        await VerifyOneAsync(_second, token);
    }

    internal async Task VerifyAfterRestartAsync(CancellationToken token)
    {
        await VerifyUnchangedAsync(token);
        _ = await Assert.That(await _first.Cache.TryUpdateAsync(_key, -1, _second.Version, token)).IsFalse();

        var first = _first.Cache.TryUpdateAsync(_key, 71, _first.Version, token);
        var second = _first.Cache.TryUpdateAsync(_key, 72, _first.Version, token);
        var changes = await Task.WhenAll(first, second);
        _ = await Assert.That(changes[0] ^ changes[1]).IsTrue();
        var updated = await _first.Cache.GetEntryAsync(_key, token);
        _ = await Assert.That((updated.Found, updated.Value)).IsEqualTo((true, changes[0] ? 71L : 72L));
        _ = await Assert.That(updated.VersionToken).IsNotNull().And.IsNotEqualTo(_first.Version);
        _ = await Assert.That(updated.ExpiresUtc).IsNotNull();

        _ = await Assert.That(await _first.Cache.RemoveAsync(_key, token)).IsTrue();
        await _first.Cache.SetAsync(_key, updated.Value, cancellationToken: token);
        _ = await Assert.That(await _first.Cache.TryUpdateAsync(_key, -2, updated.VersionToken!, token)).IsFalse();
        var recreated = await _first.Cache.GetEntryAsync(_key, token);
        _ = await Assert.That(recreated.Value).IsEqualTo(updated.Value);
        _ = await Assert.That(recreated.VersionToken).IsNotNull().And.IsNotEqualTo(updated.VersionToken);
        await VerifyOneAsync(_second, token);
    }

    internal async Task VerifyBatchAfterMoveAsync(string stationary, CancellationToken token)
    {
        var written = await _second.Cache.SetManyAsync(
            [new(stationary, 20), new(_key, _second.Value), new(stationary, 21)],
            cancellationToken: token);
        _ = await Assert.That(written.Count).IsEqualTo(3);
        _ = await Assert.That((written[0].Succeeded, written[1].Succeeded, written[2].Succeeded)).IsEqualTo((true, true, true));

        var read = await _second.Cache.GetManyAsync([_key, stationary, _key], token);
        _ = await Assert.That(read.Count).IsEqualTo(3);
        _ = await Assert.That((read[0].Succeeded, read[0].Result.Value)).IsEqualTo((true, _second.Value));
        _ = await Assert.That((read[1].Succeeded, read[1].Result.Value)).IsEqualTo((true, 21L));
        _ = await Assert.That((read[2].Succeeded, read[2].Result.Value)).IsEqualTo((true, _second.Value));
    }

    private static async Task<(ICache<long> Cache, long Value, string Version)> SeedAsync(ICache<long> cache, string key, long value, CancellationToken token)
    {
        await cache.SetAsync(key, value, new CacheEntryOptions { Expiration = TimeSpan.FromMinutes(20) }, token);
        var entry = await cache.GetEntryAsync(key, token);
        _ = await Assert.That(entry.VersionToken).IsNotNull();
        return (cache, value, entry.VersionToken!);
    }

    private async Task VerifyOneAsync((ICache<long> Cache, long Value, string Version) expected, CancellationToken token)
    {
        var entry = await Eventually.SucceedsAsync(
            (expected.Cache, Key: _key),
            static (state, stopping) => state.Cache.GetEntryAsync(state.Key, stopping),
            TimeSpan.FromSeconds(20),
            [],
            token);
        _ = await Assert.That((entry.Found, entry.Value, entry.VersionToken)).IsEqualTo((true, expected.Value, expected.Version));
        _ = await Assert.That(entry.ExpiresUtc).IsNotNull();
    }
}
