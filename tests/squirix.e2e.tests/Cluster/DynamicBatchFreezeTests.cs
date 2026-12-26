using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Networking.Scurry;
using Squirix.Server.TestKit.Hosting;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Exercises real Native SDK batches while a source quorum holds a range freeze.</summary>
public sealed class DynamicBatchFreezeTests
{
    private const string Moving = "existing-held-batch";

    /// <summary>Keeps healthy items in order and refuses both frozen mutations before applying either.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(120_000)]
    public Task HealthyBatchItemsContinueDuringFreeze(CancellationToken token) =>
        HeldCatalogHandoff.RunAsync(Moving, VerifyAsync, token);

    /// <summary>An interrupted source image is aborted and a later attempt preserves the acknowledged value.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Timeout(120_000)]
    public Task RecoversInterruptedSourceImage(CancellationToken token) =>
        HeldCatalogHandoff.RunAsync(
            Moving,
            static async (handoff, seed, stable, stopping) =>
            {
                const string cacheName = "interrupted-source";
                var options = new SquirixClientOptions { ClusterRoutingEnabled = true, Endpoints = { seed } };
                await using var client = await SquirixClient.ConnectAsync(options, HeldCatalogHandoff.ClientTls(), stopping);
                var cache = await client.GetCacheAsync<string>(cacheName, stopping);
                await cache.SetAsync(Moving, "acknowledged-before-freeze", cancellationToken: stopping);
                await cache.SetAsync(stable, "stationary", cancellationToken: stopping);
                var (interrupted, aborted, retried) = await handoff.RecoverIncompleteSourceAsync(cacheName, Moving, stopping);
                _ = await Assert.That(aborted).IsGreaterThan(interrupted);
                _ = await Assert.That(retried).IsGreaterThan(aborted);
                var recovered = await cache.GetValueAsync(Moving, stopping);
                _ = await Assert.That((recovered.Found, recovered.Value)).IsEqualTo((true, "acknowledged-before-freeze"));
                _ = await Assert.That((await cache.GetValueAsync(stable, stopping)).Value).IsEqualTo("stationary");
            },
            token);

    private static async Task VerifyAsync(HeldCatalogHandoff handoff, Uri seed, string stable, CancellationToken token)
    {
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(seed);
        await using var client = await SquirixClient.ConnectAsync(options, HeldCatalogHandoff.ClientTls(), token);
        var cache = await client.GetCacheAsync<string>("held-batch", token);
        await cache.SetAsync(Moving, "original", cancellationToken: token);
        await cache.SetAsync(stable, "before", cancellationToken: token);
        await handoff.FreezeAsync(token);

        var writes = await cache.SetManyAsync(
            [new KeyValuePair<string, string?>(stable, "first"), new KeyValuePair<string, string?>(Moving, "forbidden"), new KeyValuePair<string, string?>(stable, "last"), new KeyValuePair<string, string?>(handoff.Missing, "forbidden-create")],
            cancellationToken: token);
        await handoff.VerifyFrozenAsync(token);
        _ = await Assert.That(writes.Count).IsEqualTo(4);
        _ = await Assert.That((writes[0].Succeeded, writes[0].Result)).IsEqualTo((true, true));
        await VerifyRefusalAsync(writes[1].Error);
        _ = await Assert.That((writes[2].Succeeded, writes[2].Result)).IsEqualTo((true, true));
        await VerifyRefusalAsync(writes[3].Error);

        var reads = await cache.GetManyAsync([stable, Moving, stable], token);
        await handoff.VerifyFrozenAsync(token);
        _ = await Assert.That(reads.Count).IsEqualTo(3);
        _ = await Assert.That((reads[0].Succeeded, reads[0].Result.Value)).IsEqualTo((true, "last"));
        await VerifyRefusalAsync(reads[1].Error);
        _ = await Assert.That((reads[2].Succeeded, reads[2].Result.Value)).IsEqualTo((true, "last"));

        await handoff.ActivateAsync(token);
        _ = await Assert.That((await cache.GetValueAsync(Moving, token)).Value).IsEqualTo("original");
        _ = await Assert.That((await cache.GetValueAsync(handoff.Missing, token)).Found).IsFalse();
        _ = await Assert.That((await cache.GetValueAsync(stable, token)).Value).IsEqualTo("last");
    }

    private static async Task VerifyRefusalAsync(Exception? error)
    {
        _ = await Assert.That(error is SquirixTransportException failure &&
            string.Equals(failure.Status.Detail, ClusterNativeRedirect.Retry, StringComparison.Ordinal)).IsTrue()
            .Because(error?.Message ?? "The frozen operation unexpectedly succeeded.");
    }
}
