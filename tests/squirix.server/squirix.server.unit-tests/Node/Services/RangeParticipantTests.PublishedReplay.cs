using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    /// <summary>Replay the retained effect of a historical multi-key removal or upsert with eviction.</summary>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task PublishedMemberSurvivesSourceReplay(bool atomic, bool evictMoved, CancellationToken token)
    {
        const string cache = "cache";
        var (moved, retained) = RangePartitioner.Hash("alpha") < RangePartitioner.Hash("omega")
            ? ("alpha", "omega") : ("omega", "alpha");
        using var root = new TempDirectory("published-source-log");
        using var directory = new TempDirectory("published-replay");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        var inventory = new NodeCache<SlotValue>(storage.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.Inventory, storage.Physical.RawReader, storage.Cache);
        var change = Change with { Through = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(moved)) };
        var cut = new HandoffLogPosition(3, 2);
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(Cluster, change), Position = cut, Freeze = cut };
        var decision = new RangeDecision(change, 6);
        var catalog = Catalog(decision);
        RangeParticipant Create() => new(Cluster, Source.GroupId, () => catalog, payload,
            static (_, _) => throw new InvalidOperationException("Unexpected activation."));

        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);
        var writer = Create();
        _ = await writer.RestoreAsync(log, 1, token);
        var original = new ReplicaEntryOrigin(Source.GroupId, 1);
        foreach (var key in new[] { moved, retained })
            await storage.Cache.SetEntryAsync(NewOperationId(), new CacheKey(cache, key), Entry("old").WithReplicaOrigin(in original), null, (true, null), token);

        var factory = new ReplicaMutationFactory(storage.Cache, Source.StorageId, 2, TimeProvider.System, NullLogger.Instance)
        {
            EntryPolicy = new ReplicaEntryPolicy(Cluster, true, 3),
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
            var set = RangeMutationCodec.Read(prepared.CanonicalPayload, new(2, 2), out _);
            bytes = writer.PrepareMutation(set with { EvictedKey = evictMoved ? moved : retained });
        }

        var request = new FollowerLogAppendRequest("b", 2, 1, 1, 1, new[] { new FollowerLogEntry(2, 2, bytes) });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await log.AdvanceCommitAsync(2, token);
        await AppendAsync(log, freeze, token);
        var current = new ReplicaEntryOrigin(Target.GroupId, 13);
        var address = new CacheKey(cache, moved);
        await storage.Cache.SetEntryAsync(NewOperationId(), address, Entry("target-ack").WithReplicaOrigin(in current), null, (true, null), token);

        decision = decision with { Barrier = cut, Ready = new(9, 2), Digest = ReplicaTargetStageDigest.Empty, Decision = 8, DecisionTerm = 3,
            Applied = new(10, 2), Published = 10, PublicationTerm = 3 };
        var ranges = catalog.Ranges!;
        catalog = catalog with { Ranges = ranges with { Metadata = ranges.Metadata with
        {
            Decisions = [decision], Overlays = [RangeBatchLedger.Overlay(decision)],
        } } };

        // The published receipt alone cannot authorize a skip beyond the replay boundary.
        var incomplete = Create();
        _ = await incomplete.RestoreAsync(log, 1, token);
        var entry = new FollowerLogEntry(2, 2, bytes);
        _ = await Assert.That(async () => await incomplete.ApplyMutationAsync(entry, storage.Cache, null, token, 2))
            .Throws<ReplicaUnseededException>();
        _ = await Assert.That(payload.CurrentOrigin(address)).IsEqualTo(current);
        _ = await Assert.That(payload.CurrentOrigin(new CacheKey(cache, retained))).IsEqualTo(original);

        var applier = new ReplicaGroupApplier(storage.Cache, NullLogger.Instance, Source.StorageId, "a")
        {
            ReplicaGroup = Source.GroupId,
            RangeCluster = Cluster,
            RangeParticipant = Create(),
        };
        await applier.CatchUpAsync(log, 1, 3, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(3UL);
        _ = await Assert.That(applier.RangePrefix!.HasSourceFence(cache, moved)).IsTrue();
        _ = await Assert.That(applier.RangePrefix.HasSourceFence(cache, retained)).IsFalse();
        var actual = storage.Physical.GetEntry(address, token);
        _ = await Assert.That(actual?.ReplicaOrigin).IsEqualTo(current);
        _ = await Assert.That(Encoding.UTF8.GetString(actual!.Value.Memory.Span)).IsEqualTo("target-ack");
        var other = storage.Physical.GetEntry(new CacheKey(cache, retained), token);
        _ = await Assert.That(other == null ? null : Encoding.UTF8.GetString(other.Value.Memory.Span)).IsEqualTo(evictMoved ? "source-write" : null);
        await journal.ShutdownAsync();
        var recovered = await storage.RecoverAsync(token);
        var target = recovered.GetEntry(address, token);
        _ = await Assert.That(target?.ReplicaOrigin).IsEqualTo(current);
        _ = await Assert.That(Encoding.UTF8.GetString(target!.Value.Memory.Span)).IsEqualTo("target-ack");
        var source = recovered.GetEntry(new CacheKey(cache, retained), token);
        _ = await Assert.That(source == null ? null : Encoding.UTF8.GetString(source.Value.Memory.Span)).IsEqualTo(evictMoved ? "source-write" : null);
    }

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
        string[] names = ["red", "blue", "green"];
        Array.Sort(names, static (left, right) => RangePartitioner.Hash(left).CompareTo(RangePartitioner.Hash(right)));
        var moved = new CacheKey(cache, names[0]);
        var deleted = new CacheKey(cache, names[1]);
        var stays = new CacheKey(cache, names[2]);
        var change = Change with { Through = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(deleted.Key)) };
        var cut = new HandoffLogPosition(5, 2);
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(Cluster, change), Position = cut, Freeze = cut };
        var retirement = freeze with
        {
            Step = RangeTransferStep.Retire, Position = new(6, 2), Seal = new(9, 2), Decision = new(8, 3), Publication = new(10, 3),
        };
        var decision = new RangeDecision(change, 6, cut, retirement.Seal, retirement.Digest, 8, false, new(10, 2),
            10, retirement.Position, 11, 3, 3);
        var catalog = Catalog(new RangeDecision(change, 6));
        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);
        RangeParticipant Create() => new(Cluster, Source.GroupId, () => catalog, view.Payload,
            static (_, _) => throw new InvalidOperationException());
        var writer = Create();
        _ = await writer.RestoreAsync(log, 1, token);
        var factory = new ReplicaMutationFactory(storage.Cache, Source.StorageId, 2, TimeProvider.System, NullLogger.Instance)
        {
            EntryPolicy = new ReplicaEntryPolicy(Cluster, true, 3), RangeWriter = writer,
        };
        var applier = new ReplicaGroupApplier(storage.Cache, NullLogger.Instance, Source.StorageId, "a")
        {
            RangeCluster = Cluster, ReplicaGroup = Source.GroupId, RangeParticipant = Create(),
        };
        if (seededEmpty)
            await applier.CatchUpAsync(log, 1, 1, token);
        ulong index = 1;
        foreach (var name in names)
        {
            view.Track(cache, name, token);
            var value = name == stays.Key ? "unmoved-source" : "obsolete";
            var put = factory.PrepareSet(Guid.CreateVersion7().ToString("N"), cache, name, Entry(value), ++index);
            var entry = new FollowerLogEntry(index, 2, put.CanonicalPayload);
            var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(index, token)).Success).IsTrue();
            _ = await writer.ApplyMutationAsync(entry, null, null, token);
        }

        var fresh = new ReplicaEntryOrigin(Target.GroupId, 13);
        await storage.Cache.SetEntryAsync(NewOperationId(), moved, Entry("latest-on-target").WithReplicaOrigin(fresh), null, (true, null), token);
        var ranges = catalog.Ranges!;
        var next = change with { Attempt = Guid.NewGuid(), After = change.Through, Through = null };
        catalog = catalog with
        {
            Revision = laterFreeze ? 12UL : 10UL,
            Ranges = ranges with
            {
                Metadata = ranges.Metadata with
                {
                    Decisions = laterFreeze ? [decision, new(next, 12)] : [decision with { Cleanup = null, Released = 0 }],
                    Overlays = [RangeBatchLedger.Overlay(decision)],
                },
            },
        };
        _ = await Assert.That(async () => await applier.CatchUpAsync(log, 1, 4, token)).Throws<ReplicaUnseededException>();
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
            await AppendAsync(log, freeze with { Identity = RangeHandoffProof.Identity(Cluster, next), Position = new(7, 2), Freeze = new(7, 2) }, token);
        ulong through = laterFreeze ? 7UL : 6UL;
        await applier.CatchUpAsync(log, 1, through, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(through);
        _ = await Assert.That(applier.RangePrefix!.HasSourceFence(cache, stays.Key)).IsEqualTo(laterFreeze);
        await VerifyAsync(storage.Physical, true);
        await journal.ShutdownAsync();
        await VerifyAsync(await storage.RecoverAsync(token), true);

        async Task VerifyAsync(ICacheOwner<StoredValue> physical, bool completed)
        {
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
