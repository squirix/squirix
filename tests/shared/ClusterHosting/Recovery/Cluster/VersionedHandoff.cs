extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix.Client;
using Sdk::Squirix.Transport;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Cluster;

/// <summary>Tracks independent versions and expiry deadlines for the same key in two namespaces across a range transfer.</summary>
internal sealed class VersionedHandoff
{
    private readonly NamespaceEntry _first;
    private readonly string _key;
    private readonly NamespaceEntry _second;

    private VersionedHandoff(string key, NamespaceEntry first, NamespaceEntry second)
    {
        _key = key;
        _first = first;
        _second = second;
    }

    internal static async Task<VersionedHandoff> CreateAsync(ISquirixClient client, string key, CancellationToken token)
    {
        var first = await SeedAsync(await client.GetCacheAsync<long>("versioned-first", token), key, 70, TimeSpan.FromMinutes(10), token);
        var second = await SeedAsync(await client.GetCacheAsync<long>("versioned-second", token), key, 110, TimeSpan.FromMinutes(20), token);
        _ = await Assert.That(first.Version).IsNotEqualTo(second.Version);
        _ = await Assert.That(second.Deadline - first.Deadline).IsGreaterThan(TimeSpan.FromMinutes(9));
        return new VersionedHandoff(key, first, second);
    }

    internal async Task VerifyAfterRestartAsync(CancellationToken token)
    {
        await VerifyUnchangedAsync(token);
        _ = await Assert.That(await _first.Cache.TryUpdateAsync(_key, -1, _second.Version, token)).IsFalse();

        var first = _first.Cache.TryUpdateAsync(_key, 71, _first.Version, token);
        var second = _first.Cache.TryUpdateAsync(_key, 72, _first.Version, token);
        var changes = await Task.WhenAll(first, second);
        _ = await Assert.That(changes[0] ^ changes[1]).IsTrue();
        var (updated, elapsed) = await ReadAsync(_first.Cache, _key, token);
        _ = await Assert.That((updated.Found, updated.Value)).IsEqualTo((true, changes[0] ? 71L : 72L));
        var updatedVersion = await Assert.That(updated.VersionToken).IsNotNull();
        _ = await Assert.That(updatedVersion).IsNotEqualTo(_first.Version);
        await VerifyDeadlineAsync(updated.ExpiresUtc, elapsed, _first);

        _ = await Assert.That(await _first.Cache.RemoveAsync(_key, token)).IsTrue();
        await _first.Cache.SetAsync(_key, updated.Value, cancellationToken: token);
        _ = await Assert.That(await _first.Cache.TryUpdateAsync(_key, -2, updatedVersion, token)).IsFalse();
        var recreated = await _first.Cache.GetEntryAsync(_key, token);
        _ = await Assert.That(recreated.Value).IsEqualTo(updated.Value);
        var recreatedVersion = await Assert.That(recreated.VersionToken).IsNotNull();
        _ = await Assert.That(recreatedVersion).IsNotEqualTo(updatedVersion);
        await VerifyOneAsync(_second, token);
    }

    internal async Task VerifyBatchAfterMoveAsync(string stationary, CancellationToken token)
    {
        KeyValuePair<string, long>[] entries = [new(stationary, 20), new(_key, _second.Value), new(stationary, 21)];
        var started = Stopwatch.GetTimestamp();
        var written = await _second.Cache.SetManyAsync(entries, cancellationToken: token);
        _ = await Assert.That(written.Count).IsEqualTo(3);
        for (var index = 0; index < written.Count; index++)
        {
            if (written[index].Error is { } failure)
            {
                var (key, value) = entries[index];
                TestContext.GetRequiredCurrent().Output.WriteLine(
                    $"SetMany failed after restart index={index} key={key} value={value} started={started} finished={Stopwatch.GetTimestamp()} {DescribeError(failure)}");
            }
        }

        _ = await Assert.That((written[0].Succeeded, written[1].Succeeded, written[2].Succeeded)).IsEqualTo((true, true, true));

        var read = await _second.Cache.GetManyAsync([_key, stationary, _key], token);
        _ = await Assert.That(read.Count).IsEqualTo(3);
        if (read[1].Error is { } error)
            await TraceStationaryReadFailureAsync(_second.Cache, stationary, error, token);

        _ = await Assert.That((read[0].Succeeded, read[0].Result.Value)).IsEqualTo((true, _second.Value));
        _ = await Assert.That((read[1].Succeeded, read[1].Result.Value)).IsEqualTo((true, 21L));
        _ = await Assert.That((read[2].Succeeded, read[2].Result.Value)).IsEqualTo((true, _second.Value));
    }

    internal async Task VerifyUnchangedAsync(CancellationToken token)
    {
        await VerifyOneAsync(_first, token);
        await VerifyOneAsync(_second, token);
    }

    private static string DescribeError(Exception error) => error is SquirixTransportException transport ? $"status={transport.StatusCode}, error={error}" : $"error={error}";

    private static Task<(CacheSdk.CacheEntryResult<long> Entry, TimeSpan Elapsed)> ReadAsync(CacheSdk.ICache<long> cache, string key, CancellationToken token) => Eventually.SucceedsAsync(
        (Cache: cache, Key: key),
        static async (state, stopping) =>
        {
            var started = Stopwatch.GetTimestamp();
            var entry = await state.Cache.GetEntryAsync(state.Key, stopping);
            return (entry, Stopwatch.GetElapsedTime(started));
        },
        TimeSpan.FromSeconds(20),
        [],
        token);

    private static async Task<NamespaceEntry> SeedAsync(CacheSdk.ICache<long> cache, string key, long value, TimeSpan ttl, CancellationToken token)
    {
        await cache.SetAsync(key, value, new CacheSdk.CacheEntryOptions { Expiration = ttl }, token);
        var (entry, elapsed) = await ReadAsync(cache, key, token);
        _ = await Assert.That((entry.Found, entry.Value)).IsEqualTo((true, value));
        var version = await Assert.That(entry.VersionToken).IsNotNull();
        var expiresUtc = await Assert.That(entry.ExpiresUtc).IsNotNull();
        return new NamespaceEntry(cache, value, version, expiresUtc, elapsed);
    }

    private static async Task TraceStationaryReadFailureAsync(CacheSdk.ICache<long> cache, string key, Exception batchError, CancellationToken token)
    {
        await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"GetMany failed for the stationary key '{key}' {DescribeError(batchError)}".AsMemory(), token);

        string outcome;
        try
        {
            var result = await cache.GetValueAsync(key, token);
            outcome = $"found={result.Found}, value={result.Value}";
        }
        catch (Exception error) when (!token.IsCancellationRequested)
        {
            outcome = DescribeError(error);
        }

        await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"GetValue after the GetMany failure for '{key}': {outcome}".AsMemory(), token);
    }

    private static async Task VerifyDeadlineAsync(DateTime? deadline, TimeSpan elapsed, NamespaceEntry expected)
    {
        var confirmedDeadline = await Assert.That(deadline).IsNotNull();

        // The SDK projects the remaining TTL onto its local clock. The read can overestimate
        // the real deadline by at most its own round trip, plus wire rounding.
        var rounding = TimeSpan.FromMilliseconds(20);
        var earliest = expected.Deadline - expected.ReadDuration - rounding;
        var latest = expected.Deadline + elapsed + rounding;
        _ = await Assert.That(confirmedDeadline).IsGreaterThanOrEqualTo(earliest).And.IsLessThanOrEqualTo(latest);
    }

    private async Task VerifyOneAsync(NamespaceEntry expected, CancellationToken token)
    {
        var (entry, elapsed) = await ReadAsync(expected.Cache, _key, token);
        _ = await Assert.That((entry.Found, entry.Value, entry.VersionToken)).IsEqualTo((true, expected.Value, expected.Version));
        await VerifyDeadlineAsync(entry.ExpiresUtc, elapsed, expected);
    }

    private sealed record NamespaceEntry(CacheSdk.ICache<long> Cache, long Value, string Version, DateTime Deadline, TimeSpan ReadDuration);
}
