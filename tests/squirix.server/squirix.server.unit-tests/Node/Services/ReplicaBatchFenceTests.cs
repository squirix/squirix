using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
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
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.QuorumReadTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks requests waiting at the serialization gate of an elected leader.</summary>
public sealed class ReplicaBatchFenceTests : ServerUnitTestBase
{
    /// <summary>The frozen key sorts second in UTF-16 canonical order and first in UTF-8 interval order.</summary>
    private const string Frozen = "\uE000{b}";
    private const string Stationary = "\U00010000{b}";

    /// <summary>A queued atomic delete cannot leak a partial effect after a freeze or a change of term.</summary>
    /// <param name="demote">Revoke leadership immediately after applying the freeze.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task QueuedBatchRechecksEveryAuthority(bool demote, CancellationToken token)
    {
        using var dir = new TempDirectory("queued-batch");
        await using var registry = await OpenAsync(dir, new FakeTimeProvider(), token);
        var cache = new StubCache();
        var source = new ReplicaSourceAuthority();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, "n2", "n1") { SourceAuthority = source };
        await using var committers = Lead(registry, new ScriptedGateway(), cache, applier);
        var leader = await AuthorizeAsync(registry, committers, token);
        await cache.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, Frozen), Entry("moving"), token);
        await cache.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, Stationary), Entry("before"), token);
        var index = await LastLogIndexAsync(registry, token);
        Task atomic;
        Task moving;
        Task stable;
        using (await leader.Gate.LockAsync(token))
        {
            atomic = DeleteBothAsync(leader, token);
            moving = leader.CommitSetAsync(NewOperationId(), CacheName, Frozen, Entry("wrong"), token);
            stable = leader.CommitSetAsync(NewOperationId(), CacheName, Stationary, Entry("after"), token);
            _ = await Assert.That(atomic.IsCompleted || moving.IsCompleted || stable.IsCompleted).IsFalse();
            var upper = HandoffBoundary.FromKey(CacheName, "\U00010000{b}"u8);
            var interval = new HandoffInterval(RedisHashSlot.GetSlot(Frozen), Guid.NewGuid(), Guid.NewGuid(), 1, 2, 3, null, upper);
            source.Apply(new ReplicaSourceHandoffRecord(1, Guid.NewGuid(), new(4, 2), ReplicaSourceHandoffAction.Freeze, interval));
            if (demote)
                registry.StateFor("n2").BecomeFollower(3, false);
        }

        await RefusedAsync(atomic, token);
        await RefusedAsync(moving, token);
        if (demote)
            await RefusedAsync(stable, token);
        else
            await stable.WaitAsync(HangGuard, TimeProvider.System, token);

        _ = await Assert.That(await LastLogIndexAsync(registry, token)).IsEqualTo(demote ? index : index + 1);
        var left = await cache.GetEntryAsync(new CacheKey(CacheName, Frozen), token);
        var right = await cache.GetEntryAsync(new CacheKey(CacheName, Stationary), token);
        _ = await Assert.That(StoredValueProbe.Text(left?.Value)).IsEqualTo("moving");
        _ = await Assert.That(StoredValueProbe.Text(right?.Value)).IsEqualTo(demote ? "before" : "after");
    }

    /// <summary>An elected source using the former owner map cannot serve a key after restoring the exclusion proof.</summary>
    /// <param name="present">Whether stale local storage contains the old key.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RetiredSourceDeniesReadAndWrite(bool present, CancellationToken token)
    {
        using var dir = new TempDirectory("retired-source");
        await using var registry = await OpenAsync(dir, new FakeTimeProvider(), token);
        var cache = new StubCache();
        var source = new ReplicaSourceAuthority();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, "n2", "n1") { SourceAuthority = source };
        await using var committers = Lead(registry, new ScriptedGateway(), cache, applier);
        var leader = await AuthorizeAsync(registry, committers, token);
        if (present)
            await cache.SetEntryAsync(NewOperationId(), new CacheKey(CacheName, "b"), Entry("stale"), token);

        var index = await LastLogIndexAsync(registry, token);
        source.Restore([new ReplicaSourceHandoffSlot(RedisHashSlot.GetSlot("b"), 1, 8, new(2, 1), RetiredAll: true)]);
        var reads = new ReplicatedCache(cache, committers, true);
        await RefusedAsync(reads.GetEntryAsync(new CacheKey(CacheName, "b"), token).AsTask(), token);
        await RefusedAsync(leader.CommitSetAsync(NewOperationId(), CacheName, "b", Entry("invalid"), token), token);
        _ = await Assert.That(await LastLogIndexAsync(registry, token)).IsEqualTo(index);
        var local = await cache.GetEntryAsync(new CacheKey(CacheName, "b"), token);
        _ = await Assert.That(StoredValueProbe.Text(local?.Value)).IsEqualTo(present ? "stale" : null);
    }

    private static Task<int> DeleteBothAsync(ReplicaGroupCommitter leader, CancellationToken token)
    {
        var owners = INodeLocator.Mock(MockBehavior.Strict);
        _ = owners.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns("n2");
        var id = NewOperationId();
        var keys = ReplicaAtomicRemove.ValidateKeys([Stationary, Frozen]);
        var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
        var fingerprint = ReplicaOperationFingerprints.RemoveMany(id, CacheName, keys, encoded);
        var command = new ReplicaAtomicRemove.Request(id, CacheName, keys, encoded, fingerprint, owners.Object);
        return leader.CommitAsync(
            new ReplicaStateCommitRequest<ReplicaAtomicRemove.Request>(
                (CacheName, id, keys[0]),
                command,
                static change => change.Fingerprint,
                static (factory, change, index, stopping) => factory.AtomicRemovals.PrepareAsync(change, index, stopping))
            {
                CommitAlone = true,
            },
            ReplicaAtomicRemove.DecodeRemoved,
            token);
    }

    private static async Task RefusedAsync(Task task, CancellationToken token)
    {
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(task, HangGuard, TimeProvider.System, token);
        _ = await Assert.That(error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
    }
}
