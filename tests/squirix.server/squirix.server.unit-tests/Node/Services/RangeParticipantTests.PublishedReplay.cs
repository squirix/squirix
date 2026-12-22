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
            var keys = ReplicaAtomicRemove.ValidateKeys([moved, retained]);
            var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
            var print = ReplicaOperationFingerprints.RemoveMany(id, cache, keys, encoded);
            var removal = await factory.AtomicRemovals.PrepareAsync(new ReplicaAtomicRemove.Request(id, cache, keys, encoded, print, owners.Object), 2, token);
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
    }
}
