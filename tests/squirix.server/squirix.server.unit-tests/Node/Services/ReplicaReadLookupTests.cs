using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.QuorumReadTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Confirms that a quorum observation cannot be spent across an intervening authority change.</summary>
public sealed class ReplicaReadLookupTests : ServerUnitTestBase
{
    /// <summary>A demotion cancels a confirmed lookup even without an ownership change.</summary>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    public async Task DemotionInvalidatesLookup(CancellationToken token)
    {
        using var dir = new TempDirectory("read-generation");
        await using var registry = await OpenAsync(dir, new FakeTimeProvider(), token);
        var cache = new StubCache();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, "n2", "n1");
        await using var committers = Lead(registry, new ScriptedGateway(), cache, applier);
        _ = await AuthorizeAsync(registry, committers, token);
        await cache.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, "b"), Entry("before"), token);
        var reads = new ReplicatedCache(cache, committers, true);
        var held = await reads.FenceReadAsync(CacheName, "b", token);
        registry.StateFor("n2").BecomeFollower(3, false);

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException, NodeCacheEntry<StoredValue>?>(
            held.GetEntryAsync(token), TimeSpan.FromSeconds(3), TimeProvider.System, token);
        _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));
    }
}
