using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantReplayTests
{
    /// <summary>Replay the retained effect of a historical multi-key removal or upsert with eviction.</summary>
    /// <param name="atomic">Whether to replay an atomic removal.</param>
    /// <param name="evictMoved">Whether to evict the moved key.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task PublishedMemberSurvivesSourceReplay(bool atomic, bool evictMoved, CancellationToken token)
    {
        const string cache = "cache";
        var (moved, retained) = RangePartitioner.Hash("alpha") < RangePartitioner.Hash("omega") ? ("alpha", "omega") : ("omega", "alpha");
        using var root = new TempDirectory("published-source-log");
        using var directory = new TempDirectory("published-replay");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        var inventory = new NodeCache<SlotValue>(storage.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), storage.Physical.RawReader, storage.Cache);
        var change = Change with { Through = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(moved)) };
        var cut = new HandoffLogPosition(3, 2);
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, change), Position = cut, Freeze = cut };
        var decision = new RangeDecision(change, 6);
        var catalog = Catalog(decision);

        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);
        var writer = Create();
        _ = await writer.RestoreAsync(log, 1, token);
        var original = new ReplicaEntryOrigin(Source.GroupId, 1);
        foreach (var key in new[] { moved, retained })
            await storage.Cache.SetEntryAsync(NewOperationId(), new CacheKey(cache, key), Entry("old").WithReplicaOrigin(in original), null, (true, null), token);

        var bytes = await PublishedReplay.AppendPublishedAsync(log, writer, storage, (moved, retained), (atomic, evictMoved), token);
        await AppendAsync(log, freeze, token);
        var current = new ReplicaEntryOrigin(Target.GroupId, 13);
        var address = new CacheKey(cache, moved);
        await storage.Cache.SetEntryAsync(NewOperationId(), address, Entry("target-ack").WithReplicaOrigin(in current), null, (true, null), token);

        catalog = PublishedReplay.Publish(catalog, decision, cut);

        // The published receipt alone cannot authorize a skip beyond the replay boundary.
        var incomplete = Create();
        _ = await incomplete.RestoreAsync(log, 1, token);
        var entry = new FollowerLogEntry(2, 2, bytes);
        _ = await Assert.That(incomplete.ApplyMutationAsync(entry, storage.Cache, null, token, 2).AsTask()).Throws<ReplicaUnseededException>();
        _ = await Assert.That(payload.CurrentOrigin(address)).IsEqualTo(current);
        _ = await Assert.That(payload.CurrentOrigin(new CacheKey(cache, retained))).IsEqualTo(original);

        await PublishedReplay.VerifySourceAsync(log, storage, Create, (address, retained), (current, evictMoved), token);
        await journal.ShutdownAsync();
        await PublishedReplay.VerifyRecoveredAsync(await storage.RecoverAsync(token), address, retained, current, evictMoved, token);
        return;

        RangeParticipant Create()
        {
            return new RangeParticipant(ClusterId, Source.GroupId, () => catalog, payload, static (_, _) => throw new InvalidOperationException("Unexpected activation."));
        }
    }

    /// <summary>Checks that catch up keeps colocated target value.</summary>
    /// <param name="laterFreeze">Whether a subsequent freeze is present.</param>
    /// <param name="seededEmpty">Whether to seed an empty image.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task CatchUpKeepsColocatedTargetValue(bool laterFreeze, bool seededEmpty, CancellationToken token)
    {
        using var root = new TempDirectory("range-retired-mutations");
        using var data = new TempDirectory("range-colocated-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var storage = new FusedWriteHarness(data, journal);
        var view = new ReceiverView(storage);
        const string cache = "cache";
        var (names, moved, deleted, stays) = PublishedReplay.ColocatedKeys(cache);
        var change = Change with { Through = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(deleted.Key)) };
        var (freeze, retirement, decision) = PublishedReplay.ColocatedTransfer(change);
        var catalog = Catalog(new RangeDecision(change, 6));
        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);

        var applier = await PublishedReplay.SeedColocatedAsync((log, Create), storage, view, (names, stays), seededEmpty, token);

        var fresh = new ReplicaEntryOrigin(Target.GroupId, 13);
        await storage.Cache.SetEntryAsync(NewOperationId(), moved, Entry("latest-on-target").WithReplicaOrigin(in fresh), null, (true, null), token);
        (catalog, var next) = PublishedReplay.PublishColocated(catalog, change, decision, laterFreeze);
        _ = await Assert.That(applier.CatchUpAsync(log, 1, 4, token)).Throws<ReplicaUnseededException>();
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(1UL);
        await VerifyAsync(storage.Physical, false);
        await AppendAsync(log, freeze, token);
        if (!laterFreeze)
        {
            // The target has deleted the second key, but the source retirement is not committed yet.
            // Recover at the freeze itself so a subsequent cleanup cannot hide a resurrected value.
            await applier.CatchUpAsync(log, 1, 5, token);
            _ = await Assert.That(applier.AppliedIndex).IsEqualTo(5UL);
            await VerifyAsync(storage.Physical, true);
            var pending = catalog.Ranges!;
            catalog = catalog with
            {
                Revision = 11,
                Ranges = pending with { Metadata = pending.Metadata with { Decisions = [decision] } },
            };
        }

        await AppendAsync(log, retirement, token);
        if (laterFreeze)
            await AppendAsync(log, freeze with { Identity = RangeHandoffProof.Identity(ClusterId, next), Position = new HandoffLogPosition(7, 2), Freeze = new HandoffLogPosition(7, 2) }, token);
        var through = laterFreeze ? 7UL : 6UL;
        await applier.CatchUpAsync(log, 1, through, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(through);
        _ = await Assert.That(applier.RangePrefix!.HasSourceFence(cache, stays.Key)).IsEqualTo(laterFreeze);
        await VerifyAsync(storage.Physical, true);
        await journal.ShutdownAsync();
        await VerifyAsync(await storage.RecoverAsync(token), true);
        return;

        RangeParticipant Create()
        {
            return new RangeParticipant(ClusterId, Source.GroupId, () => catalog, view.Payload, static (_, _) => throw new InvalidOperationException());
        }

        Task VerifyAsync(ICacheOwner<StoredValue> physical, bool completed)
        {
            return PublishedReplay.VerifyValuesAsync(physical, completed, (moved, deleted, stays), fresh, token);
        }
    }

    private static class PublishedReplay
    {
        internal static async Task VerifyRecoveredAsync(
            ICacheOwner<StoredValue> recovered,
            CacheKey address,
            string retained,
            ReplicaEntryOrigin current,
            bool evictMoved,
            CancellationToken token)
        {
            var target = recovered.GetEntry(address, token);
            _ = await Assert.That(target?.ReplicaOrigin).IsEqualTo(current);
            _ = await Assert.That(Encoding.UTF8.GetString(target!.Value.Memory.Span)).IsEqualTo("target-ack");
            var source = recovered.GetEntry(new CacheKey(address.Namespace, retained), token);
            _ = await Assert.That(source == null ? null : Encoding.UTF8.GetString(source.Value.Memory.Span)).IsEqualTo(evictMoved ? "source-write" : null);
        }

        internal static (string[] Names, CacheKey Moved, CacheKey Deleted, CacheKey Stays) ColocatedKeys(string cache)
        {
            string[] names = ["red", "blue", "green"];
            Array.Sort(names, static (left, right) => RangePartitioner.Hash(left).CompareTo(RangePartitioner.Hash(right)));
            return (names, new CacheKey(cache, names[0]), new CacheKey(cache, names[1]), new CacheKey(cache, names[2]));
        }

        internal static async Task VerifySourceAsync(
            IFollowerLog log,
            FusedWriteHarness storage,
            Func<RangeParticipant> create,
            (CacheKey Address, string Retained) keys,
            (ReplicaEntryOrigin Current, bool EvictMoved) expected,
            CancellationToken token)
        {
            var (address, retained) = keys;
            var (current, evictMoved) = expected;
            const string cache = "cache";
            var applier = new ReplicaGroupApplier(storage.Cache, NullLogger.Instance, Source.StorageId, "a")
            {
                ReplicaGroup = Source.GroupId,
                RangeCluster = ClusterId,
                RangeParticipant = create(),
            };
            await applier.CatchUpAsync(log, 1, 3, token);
            _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
            _ = await Assert.That(applier.RangePrefix!.HasSourceFence(cache, address.Key)).IsTrue();
            _ = await Assert.That(applier.RangePrefix.HasSourceFence(cache, retained)).IsFalse();
            var actual = storage.Physical.GetEntry(address, token);
            _ = await Assert.That(actual?.ReplicaOrigin).IsEqualTo(current);
            _ = await Assert.That(Encoding.UTF8.GetString(actual!.Value.Memory.Span)).IsEqualTo("target-ack");
            var other = storage.Physical.GetEntry(new CacheKey(cache, retained), token);
            _ = await Assert.That(other == null ? null : Encoding.UTF8.GetString(other.Value.Memory.Span)).IsEqualTo(evictMoved ? "source-write" : null);
        }

        internal static async Task<ReadOnlyMemory<byte>> AppendPublishedAsync(
            IFollowerLog log,
            RangeParticipant writer,
            FusedWriteHarness storage,
            (string Moved, string Retained) keysToWrite,
            (bool Atomic, bool EvictMoved) options,
            CancellationToken token)
        {
            var (moved, retained) = keysToWrite;
            var (atomic, evictMoved) = options;
            const string cache = "cache";
            var factory = new ReplicaMutationFactory(storage.Cache, Source.StorageId, 2, TimeProvider.System, NullLogger.Instance)
            {
                EntryPolicy = new ReplicaEntryPolicy(ClusterId, true, 3),
                RangeWriter = writer,
            };
            var id = Guid.CreateVersion7().ToString("N");
            ReadOnlyMemory<byte> bytes;
            if (atomic)
            {
                var owners = INodeLocator.Mock(MockBehavior.Strict);
                var keys = ReplicaAtomicRemove.ValidateKeys([moved, retained, moved]);
                var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
                var print = ReplicaOperationFingerprints.RemoveMany(id, cache, keys, encoded);
                var removal = await factory.AtomicRemovals.PrepareAsync(new ReplicaAtomicRemove.Request(id, cache, keys, encoded, print, owners.Object), 2, token);
                _ = await Assert.That((removal.LogIndex, ReplicaAtomicRemove.DecodeRemoved(removal.OutcomePayload),
                    Encoding.UTF8.GetString(removal.RoutingKey.Span))).IsEqualTo((2UL, 2, keys[0]));
                bytes = removal.CanonicalPayload;
            }
            else
            {
                var prepared = factory.PrepareSet(id, cache, evictMoved ? retained : moved, Entry("source-write"), 2);
                var set = RangeMutationCodec.Read(prepared.CanonicalPayload, new HandoffLogPosition(2, 2), out _);
                bytes = writer.PrepareMutation(set with { EvictedKey = evictMoved ? moved : retained });
            }

            var request = new FollowerLogAppendRequest("b", 2, 1, 1, 1, new[] { new FollowerLogEntry(2, 2, bytes) });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await log.AdvanceCommitAsync(2, token);
            return bytes;
        }

        internal static CatalogCheckpoint Publish(CatalogCheckpoint catalog, RangeDecision decision, HandoffLogPosition cut)
        {
            decision = decision with
            {
                Barrier = cut,
                Ready = new HandoffLogPosition(9, 2),
                Digest = ReplicaTargetStageDigest.Empty,
                Decision = 8,
                DecisionTerm = 3,
                Applied = new HandoffLogPosition(10, 2),
                Published = 10,
                PublicationTerm = 3,
            };
            var ranges = catalog.Ranges!;
            return catalog with
            {
                Ranges = ranges with
                {
                    Metadata = ranges.Metadata with
                    {
                        Decisions = [decision],
                        Overlays = [RangeBatchLedger.Overlay(decision)],
                    },
                },
            };
        }

        internal static (RangeTransferRecord Freeze, RangeTransferRecord Retirement, RangeDecision Decision) ColocatedTransfer(RangeChange change)
        {
            var cut = new HandoffLogPosition(5, 2);
            var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, change), Position = cut, Freeze = cut };
            var retirement = freeze with
            {
                Step = RangeTransferStep.Retire,
                Position = new HandoffLogPosition(6, 2),
                Seal = new HandoffLogPosition(9, 2),
                Decision = new HandoffLogPosition(8, 3),
                Publication = new HandoffLogPosition(10, 3),
            };
            var decision = new RangeDecision(
                change,
                6,
                cut,
                retirement.Seal,
                retirement.Digest,
                8,
                false,
                new HandoffLogPosition(10, 2),
                10,
                retirement.Position,
                11,
                3,
                3);
            return (freeze, retirement, decision);
        }

        internal static async Task<ReplicaGroupApplier> SeedColocatedAsync(
            (IFollowerLog Log, Func<RangeParticipant> Create) group,
            FusedWriteHarness storage,
            ReceiverView view,
            (string[] Names, CacheKey Stays) values,
            bool seededEmpty,
            CancellationToken token)
        {
            var (log, create) = group;
            var (names, stays) = values;
            const string cache = "cache";
            var writer = create();
            _ = await writer.RestoreAsync(log, 1, token);
            var factory = new ReplicaMutationFactory(storage.Cache, Source.StorageId, 2, TimeProvider.System, NullLogger.Instance)
            {
                EntryPolicy = new ReplicaEntryPolicy(ClusterId, true, 3),
                RangeWriter = writer,
            };
            var applier = new ReplicaGroupApplier(storage.Cache, NullLogger.Instance, Source.StorageId, "a")
            {
                RangeCluster = ClusterId,
                ReplicaGroup = Source.GroupId,
                RangeParticipant = create(),
            };
            if (seededEmpty)
                await applier.CatchUpAsync(log, 1, 1, token);
            ulong index = 1;
            foreach (var name in names)
            {
                view.Track(cache, name, token);
                var value = string.Equals(name, stays.Key, StringComparison.Ordinal) ? "unmoved-source" : "obsolete";
                var put = factory.PrepareSet(Guid.CreateVersion7().ToString("N"), cache, name, Entry(value), ++index);
                var entry = new FollowerLogEntry(index, 2, put.CanonicalPayload);
                var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
                _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
                _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();
                _ = await writer.RestoreAsync(log, index, token);
            }

            return applier;
        }

        internal static (CatalogCheckpoint Catalog, RangeChange Next) PublishColocated(
            CatalogCheckpoint catalog,
            RangeChange change,
            RangeDecision decision,
            bool laterFreeze)
        {
            var ranges = catalog.Ranges!;
            var next = change with { Attempt = Guid.NewGuid(), After = change.Through, Through = null };
            catalog = catalog with
            {
                Revision = laterFreeze ? 12UL : 10UL,
                Ranges = ranges with
                {
                    Metadata = ranges.Metadata with
                    {
                        Decisions = laterFreeze ? [decision, new RangeDecision(next, 12)] : [decision with { Cleanup = null, Released = 0 }],
                        Overlays = [RangeBatchLedger.Overlay(decision)],
                    },
                },
            };
            return (catalog, next);
        }

        internal static async Task VerifyValuesAsync(
            ICacheOwner<StoredValue> physical,
            bool completed,
            (CacheKey Moved, CacheKey Deleted, CacheKey Stays) keys,
            ReplicaEntryOrigin fresh,
            CancellationToken token)
        {
            var (moved, deleted, stays) = keys;
            var current = physical.GetEntry(moved, token);
            _ = await Assert.That(current?.ReplicaOrigin).IsEqualTo(fresh);
            _ = await Assert.That(Encoding.UTF8.GetString(current!.Value.Memory.Span)).IsEqualTo("latest-on-target");
            _ = await Assert.That(physical.GetEntry(deleted, token)).IsNull();
            var retained = physical.GetEntry(stays, token);
            _ = await Assert.That(retained == null ? null : Encoding.UTF8.GetString(retained.Value.Memory.Span))
                .IsEqualTo(completed ? "unmoved-source" : null);
        }
    }
}
