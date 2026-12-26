using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Core;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Logging;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Acorin;

/// <summary>Exercises the backing quota on the durable write path.</summary>
public sealed class QuotaTests : NodeIntegrationTestBase
{
    /// <summary>A full SSD tier still applies committed writes and allows later journal operations.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalAcceptsWritesAtBackingLimit(CancellationToken cancellationToken)
    {
        const string nodeId = "node-a";
        var options = new IntegrationStartOptions
        {
            UsePersistence = true,
            ServicesConfigure = static services => services.RemoveAll<PayloadStore>()
                                                           .AddSingleton(static _ => PayloadStore.Create(
                                                                new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance),
                                                                128L << 20,
                                                                true)),
        };

        await using var cluster = await StartClusterAsync(nodeId, options, cancellationToken);
        var cache = cluster[nodeId].GetRequiredService<IRequestCache<StoredValue>>();
        await cache.SetEntryAsync("first", new CacheKey("default", "key"), Entry("first"), cancellationToken);
        await cache.SetEntryAsync("second", new CacheKey("default", "key"), Entry("second"), cancellationToken);
        var result = await cache.GetValueAsync(new CacheKey("default", "key"), cancellationToken);
        _ = await Assert.That(result.Found).IsTrue();
        _ = await Assert.That(result.Value.Memory.Span.SequenceEqual("second"u8)).IsTrue();
    }

    private static NodeCacheEntry<StoredValue> Entry(string text) => new(StoredValue.FromText(text));
}
