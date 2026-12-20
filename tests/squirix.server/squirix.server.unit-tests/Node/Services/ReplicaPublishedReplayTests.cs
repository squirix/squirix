using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Replays pre-freeze mutations after publication while the source has not yet retired.</summary>
public sealed class ReplicaPublishedReplayTests
{
    private const string Cache = "cache";
    private const string Moved = "b{pending}";
    private const string Retained = "z{pending}";

    /// <summary>Apply just the retained effect of a historical removal or an upsert paired with eviction.</summary>
    /// <param name="atomic">Use a multi-key removal.</param>
    /// <param name="evictMoved">Use the moved key as the eviction victim.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task PublishedMemberSurvivesSourceReplay(bool atomic, bool evictMoved, CancellationToken token)
    {
        using var directory = new TempDirectory("published-replay");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        var source = Guid.NewGuid();
        var group = source.ToString("N");
        var cluster = Guid.NewGuid();
        var intent = new HandoffInterval(RedisHashSlot.GetSlot(Moved), source, Guid.NewGuid(), 1, 3, 5, null, HandoffBoundary.FromKey(Cache, "z{pending}"u8));
        var freeze = new ReplicaSourceHandoffRecord(1, cluster, new(2, 1), ReplicaSourceHandoffAction.Freeze, intent);
        foreach (var key in new[] { Moved, Retained })
            await storage.Cache.SetEntryAsync(NewOperationId(), new CacheKey(Cache, key), Entry("old"), null, (true, null), token);

        var mutation = await PrepareAsync(storage, (cluster, group), atomic, evictMoved, token);
        await using var log = new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        await log.OpenSeededAsync(token);
        FollowerLogEntry[] entries = [new(1, 1, mutation.CanonicalPayload), new(2, 1, ReplicaSourceHandoffCodec.Encode(freeze))];
        _ = await Assert.That((await log.AppendAsync(new FollowerLogAppendRequest("n1", 1, 0, 0, 0, entries), token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(2, token)).Success).IsTrue();
        var current = new ReplicaEntryOrigin(intent.Target, 13);
        await storage.Cache.SetEntryAsync(NewOperationId(), new CacheKey(Cache, Moved), Entry("target-ack").WithReplicaOrigin(in current), null, (true, null), token);
        var routing = new PublishedRoute(freeze);
        _ = await Assert.That(routing.IsPublishedSource(source, 2, Cache, Moved)).IsFalse();
        _ = await Assert.That(routing.IsPublishedSource(intent.Target, 1, Cache, Moved)).IsFalse();
        _ = await Assert.That(routing.IsPublishedSource(source, 1, Cache, "a{pending}")).IsTrue();
        _ = await Assert.That(routing.IsPublishedSource(source, 1, Cache, Retained)).IsFalse();
        var applier = new ReplicaGroupApplier(storage.Cache, NullLogger.Instance, group, "n1")
        {
            Owners = routing,
            ReplicaGroup = source,
            SourceAuthority = new ReplicaSourceAuthority(routing, group),
        };
        await applier.CatchUpAsync(log, 0, 2, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(2UL);
        _ = await Assert.That(applier.SourceAuthority.Blocks(Cache, Moved)).IsTrue();
        var moved = storage.Physical.GetEntry(new CacheKey(Cache, Moved), token);
        _ = await Assert.That(moved?.ReplicaOrigin).IsEqualTo(current);
        _ = await Assert.That(Encoding.UTF8.GetString(moved!.Value.Memory.Span)).IsEqualTo("target-ack");
        var retained = storage.Physical.GetEntry(new CacheKey(Cache, Retained), token);
        _ = await Assert.That(retained == null ? null : Encoding.UTF8.GetString(retained.Value.Memory.Span)).IsEqualTo(evictMoved ? "source-write" : null);
    }

    private static async Task<PreparedReplicaMutation> PrepareAsync(
        FusedWriteHarness storage, (Guid Cluster, string Group) prior, bool atomic, bool evictMoved, CancellationToken token)
    {
        var victim = evictMoved ? Moved : Retained;
        var factory = new ReplicaMutationFactory(storage.Cache, prior.Group, 1, TimeProvider.System, NullLogger.Instance, _ => new CacheKey(Cache, victim))
        {
            SourceAuthority = new ReplicaSourceAuthority(),
            EntryPolicy = new ReplicaEntryPolicy(prior.Cluster),
        };
        var id = NewOperationId();
        if (!atomic)
            return factory.PrepareSet(id, Cache, evictMoved ? Retained : Moved, Entry("source-write"), 1);

        var old = INodeLocator.Mock(MockBehavior.Strict);
        _ = old.GetOwner(Cache, Moved).Returns(prior.Group);
        _ = old.GetOwner(Cache, Retained).Returns(prior.Group);
        var keys = ReplicaAtomicRemove.ValidateKeys([Moved, Retained]);
        var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
        var print = ReplicaOperationFingerprints.RemoveMany(id, Cache, keys, encoded);
        return await factory.AtomicRemovals.PrepareAsync(new ReplicaAtomicRemove.Request(id, Cache, keys, encoded, print, old.Object), 1, token);
    }

    private sealed class PublishedRoute : INodeLocator, ISlotEpochAuthority
    {
        private readonly CatalogCheckpoint _view;

        internal PublishedRoute(ReplicaSourceHandoffRecord freeze)
        {
            var intent = freeze.Intent;
            var slots = new CatalogSlotMap(1, [new CatalogSlotRange(0, RedisHashSlot.Count, intent.Source, intent.Epoch)]);
            var decision = new CatalogTransferDecision(freeze.Position, new(9, 2), ReplicaTargetStageDigest.Empty);
            var batch = new CatalogTransferBatch(intent.AttemptIndex, intent.Upper, decision, 6) { PublishedActivation = new(10, 2), PublicationIndex = 7 };
            var claim = new CatalogTransferClaim(intent.Slot, intent.Source, intent.Target, intent.Epoch, intent.ClaimIndex, Batch: batch);
            _view = new CatalogCheckpoint(freeze.ClusterId, 7, slots, null) { Transfers = [claim] };
        }

        public string GetOwner(string cacheName, string key)
        {
            var claim = _view.Transfers[0];
            return (claim.RoutesToTarget(cacheName, key) ? claim.Target : claim.Source).ToString("N");
        }

        public bool IsPublishedSource(Guid source, ulong index, string cache, string key) =>
            CatalogOwnerLocator.CoversSourceEffect(_view, source, index, cache, key);

        public bool ServesAfter(string group, string cache, string key, int slot, ulong epoch) => false;

        public bool HasPublishedActivation(HandoffInterval intent, ulong decisionIndex) => throw new NotSupportedException();

        public bool? IsSourceAssignedLocally(Guid source, ulong decisionIndex) => false;

        public bool? CanApplyActivation(HandoffInterval intent, ulong decisionIndex, string cache, string key) => throw new NotSupportedException();
    }
}
