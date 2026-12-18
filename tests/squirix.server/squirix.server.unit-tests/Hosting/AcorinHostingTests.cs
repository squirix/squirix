using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Exercises the payload engine selected by default through the real node cache pipeline.</summary>
public sealed class AcorinHostingTests
{
    /// <summary>Reads values through the default node, replaces the stored type and removes the entry.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HostUsesPayloadStore(CancellationToken cancellationToken)
    {
        var services = TestNodeBuilder.CreateServices();
        var port = ListenPortPool.ServerUnitTests.AllocatePort();
        _ = await services.ConfigureNodeAsync(
            options => options.Uri = new Uri(NodeInvariantIndexStrings.FormatHttpsOrigin("localhost", port)),
            loadDiscoveredSettings: false,
            cancellationToken: cancellationToken);
        await using var host = services.BuildNode();
        var cache = host.Services.GetRequiredService<IRequestCache<StoredValue>>();
        var nodeCache = host.Services.GetRequiredService<NodeCache<StoredValue>>();
        var ownerCache = host.Services.GetRequiredService<ILocalCacheOwner<StoredValue>>();
        var mutations = host.Services.GetRequiredService<ILocalCacheMutationOperations<StoredValue>>();
        var engine = host.Services.GetRequiredService<PayloadStore>();
        _ = await Assert.That(ReferenceEquals(nodeCache, ownerCache)).IsTrue();
        _ = await Assert.That(ReferenceEquals(nodeCache, mutations)).IsTrue();
        _ = await Assert.That(ReferenceEquals(engine, host.Services.GetRequiredService<PayloadStore>())).IsTrue();

        var payload = new byte[4097];
        payload.AsSpan().Fill(42);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(payload));
        for (var i = 0; i < 40; i++)
            await cache.SetEntryAsync("set", new CacheKey("default", i.ToString(CultureInfo.InvariantCulture)), entry, cancellationToken);

        for (var i = 0; i < 40; i++)
        {
            var offloaded = await cache.GetValueAsync(new CacheKey("default", i.ToString(CultureInfo.InvariantCulture)), cancellationToken);
            _ = await Assert.That(offloaded.Found).IsTrue();
            _ = await Assert.That(offloaded.Value.Memory.Span.SequenceEqual(payload)).IsTrue();
        }

        await cache.SetEntryAsync("replace", new CacheKey("default", "0"), new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42)), cancellationToken);
        var replacement = await cache.GetValueAsync(new CacheKey("default", "0"), cancellationToken);
        _ = await Assert.That(replacement.Value.Integer).IsEqualTo(42L);
        _ = await cache.RemoveAsync("remove", new CacheKey("default", "0"), cancellationToken);
        var removed = await cache.GetValueAsync(new CacheKey("default", "0"), cancellationToken);
        _ = await Assert.That(removed.Found).IsFalse();
    }
}
