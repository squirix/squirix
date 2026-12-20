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
    /// <summary>An aborted freeze restores service only to fresh reads. A demotion cancels the old lookup even without a freeze.</summary>
    /// <param name="demote">Revoke the term instead of the slot generation.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AuthorityChangeInvalidatesLookup(bool demote, CancellationToken token)
    {
        using var dir = new TempDirectory("read-generation");
        await using var registry = await OpenAsync(dir, new FakeTimeProvider(), token);
        var cache = new StubCache();
        var source = new ReplicaSourceAuthority();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, "n2", "n1") { SourceAuthority = source };
        await using var committers = Lead(registry, new ScriptedGateway(), cache, applier);
        _ = await AuthorizeAsync(registry, committers, token);
        await cache.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, "b"), Entry("before"), token);
        var reads = new ReplicatedCache(cache, committers, true);
        var held = await reads.FenceReadAsync(CacheName, "b", token);
        if (demote)
        {
            registry.StateFor("n2").BecomeFollower(3, false);
        }
        else
        {
            var interval = new HandoffInterval(RedisHashSlot.GetSlot("b"), Guid.NewGuid(), Guid.NewGuid(), 1, 2, 3, null, null);
            var freeze = new ReplicaSourceHandoffRecord(1, Guid.NewGuid(), new(4, 2), ReplicaSourceHandoffAction.Freeze, interval);
            source.Apply(freeze);
            _ = await Assert.That(source.Blocks(CacheName, "b")).IsTrue();
            source.Apply(freeze with { Position = new(5, 2), Action = ReplicaSourceHandoffAction.Abort, DecisionIndex = 4 });
            _ = await Assert.That(source.Blocks(CacheName, "b")).IsFalse();
            var fresh = await reads.GetEntryAsync(new CacheKey(CacheName, "b"), token);
            _ = await Assert.That(StoredValueProbe.Text(fresh?.Value)).IsEqualTo("before");
        }

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException, NodeCacheEntry<StoredValue>?>(
            held.GetEntryAsync(token), TimeSpan.FromSeconds(3), TimeProvider.System, token);
        var detail = demote ? ServerOpContract.ReadQuorumUnconfirmedDetail : ServerOpContract.SlotTransferInProgressDetail;
        _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, detail));
    }
}
