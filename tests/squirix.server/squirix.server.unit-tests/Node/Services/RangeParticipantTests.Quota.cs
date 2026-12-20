using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Primitives;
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
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    /// <summary>AR18. Reconstruct the same charges from the WAL and from a compacted range image plus its suffix.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task QuotaReplaysExactVictimAndNamespace(bool compact, CancellationToken token)
    {
        using var root = new TempDirectory("quota-wal");
        using var data = new TempDirectory("quota-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var fixture = new QuotaFixture(harness);
        var first = new CacheKey("cache", "held");
        var other = new CacheKey("other", first.Key);
        var incoming = new CacheKey("cache", "gone");
        var deadline = fixture.Clock.GetUtcNow().UtcDateTime.AddSeconds(1);
        await using (var registry = Registry(root))
        {
            var log = await fixture.OpenAsync(registry, token);
            var factory = fixture.Factory(fixture.Owner.InspectGrant);
            var original = fixture.Set(factory, first, 2);
            var initial = await fixture.CommitAsync(log, original, token);
            await CheckChargeAsync(initial, first);
            var replacement = fixture.Set(factory, first, 3, deadline);
            _ = await Assert.That(QuotaRecord(replacement).EvictedKey).IsNull();
            var overwritten = await fixture.CommitAsync(log, replacement, token);
            await CheckChargeAsync(overwritten, first);
            var independent = fixture.Set(factory, other, 4);
            _ = await Assert.That(QuotaRecord(independent).EvictedKey).IsNull();
            var charged = await fixture.CommitAsync(log, independent, token);
            await CheckChargeAsync(charged, first);
            await CheckChargeAsync(charged, other);
            if (compact)
            {
                log.BindRangeCapture(Cluster, fixture.Participant.Capture);
                _ = await Assert.That(await log.CompactThroughAsync(4, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }

            fixture.Clock.Advance(TimeSpan.FromSeconds(2));
            _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(first, token)!.ExpiresUtc).IsEqualTo(deadline);
            var insert = fixture.Set(factory, incoming, 5);
            _ = await Assert.That(QuotaRecord(insert).EvictedKey).IsEqualTo(first.Key);
            var result = await fixture.CommitAsync(log, insert, token);
            await CheckChargeAsync(result, incoming);
            await CheckChargeAsync(result, other);
            _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(first, token)).IsNull();
            _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(other, token)!.Value.Integer).IsEqualTo(4L);
            _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(incoming, token)!.Value.Integer).IsEqualTo(5L);
            _ = await Assert.That(fixture.Owner.EntryCount).IsEqualTo(2);
        }

        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, fixture.Plan, token);
        var recovered = fixture.CreateParticipant();
        var prefix = await recovered.RestoreAsync(durable, 5, token);
        _ = await ReplicaOutcomeRecovery.RestoreAsync(durable, fixture.Clock, token, trackRoutingKey: true);
        _ = await Assert.That(durable.Idempotency.OutcomesRebuilt).IsTrue();
        _ = await Assert.That(prefix!.Image.Quota).IsEqualTo(new RangeQuotaShare(1, 1));
        _ = await Assert.That(prefix.Image.Receipts.Length).IsEqualTo(4);
        await CheckChargeAsync(prefix.Image, incoming);
        await CheckChargeAsync(prefix.Image, other);
        var packed = RangeGroupImage.Unpack(recovered.Capture(5).Span);
        await CheckChargeAsync(packed, incoming);
        await CheckChargeAsync(packed, other);
        _ = await Assert.That(recovered.SelectVictim(first, fixture.Owner.InspectGrant)).IsEqualTo(incoming);
    }

    /// <summary>A grant cannot pay for an insertion with an absent, foreign or already frozen victim.</summary>
    [Test]
    public async Task QuotaRejectsMissingForeignAndFrozenVictims(CancellationToken token)
    {
        using var root = new TempDirectory("quota-fence");
        using var data = new TempDirectory("quota-fence-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var fixture = new QuotaFixture(new FusedWriteHarness(data, journal));
        await using var registry = Registry(root);
        var log = await fixture.OpenAsync(registry, token);
        var first = new CacheKey("cache", "held");
        var incoming = new CacheKey("cache", "gone");
        var factory = fixture.Factory(fixture.Owner.InspectGrant);
        var applied = await fixture.CommitAsync(log, fixture.Set(factory, first, 2), token);
        await CheckChargeAsync(applied, first);
        _ = await Assert.That(() => RangeCharges.Select(applied with { Quota = null }, incoming, fixture.Owner.InspectGrant))
            .Throws<ServerCallException>();
        var empty = applied with { Quota = new RangeQuotaShare(1, 0), Grants = [] };
        var local = await Assert.That(() => RangeCharges.Select(empty, incoming, static (_, _) => (false, null)))
            .Throws<ServerCallException>();
        _ = await Assert.That(local!.Message).IsEqualTo("range_namespace_grant_exhausted");
        _ = await Assert.That(local.RefusedBeforeAppend).IsTrue();
        var full = await Assert.That(() => RangeCharges.Select(applied, incoming, static (_, _) => (false, null)))
            .Throws<ServerCallException>();
        _ = await Assert.That(full!.Message).IsEqualTo("range_namespace_capacity_exhausted");
        _ = await Assert.That(full.RefusedBeforeAppend).IsTrue();
        foreach (CacheKey? candidate in new CacheKey?[] { null, new("other", first.Key), new("cache", "unknown") })
        {
            var wrong = fixture.Factory((_, _) => (false, candidate));
            _ = await Assert.That(() => fixture.Set(wrong, incoming, 3)).Throws<ServerCallException>();
        }

        _ = await Assert.That(() => fixture.Set(fixture.Factory(null), incoming, 3)).Throws<ServerCallException>();
        _ = await Assert.That(() => fixture.Set(fixture.Factory(static (_, _) => (true, null)), incoming, 3)).Throws<ServerCallException>();
        var next = fixture.Set(factory, incoming, 3);
        var record = QuotaRecord(next);
        _ = await Assert.That(record.EvictedKey).IsEqualTo(first.Key);
        _ = await Assert.That(() => fixture.Participant.PrepareMutation(record with { EvictedKey = null }))
            .Throws<InvalidDataException>();
        _ = await Assert.That(() => fixture.Participant.PrepareMutation(record with { EvictedKey = "unknown" }))
            .Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeCharges.Apply(applied, record with { EvictedKey = null }, ReplicaEffectKind.Upsert))
            .Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeCharges.Apply(applied, record with { EvictedKey = "unknown" }, ReplicaEffectKind.Upsert))
            .Throws<InvalidDataException>();

        var cut = new HandoffLogPosition(3, 2);
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(Cluster, fixture.Move), Position = cut, Freeze = cut };
        await AppendAsync(log, freeze, token);
        var fenced = await fixture.Participant.ApplyAsync(freeze, token);
        _ = await log.AdvanceAppliedAsync(3, token);
        _ = await Assert.That(fenced.Covers(Cluster, 3, 1, 2, incoming.Namespace, incoming.Key)).IsTrue();
        _ = await Assert.That(fenced.Covers(Cluster, 3, 1, 2, first.Namespace, first.Key)).IsFalse();
        _ = await Assert.That(() => fixture.Set(factory, incoming, 4)).Throws<ServerCallException>();
        _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(3UL);
        _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(first, token)!.Value.Integer).IsEqualTo(2L);
        _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(incoming, token)).IsNull();
        // The physical key stays pinned. Its unit is in transit, unavailable for replacement at the donor.
        var held = Array.Find(fenced.Image.Grants, grant => grant.Cache == first.Namespace)!;
        _ = await Assert.That(held.Keys.Count).IsEqualTo(1);
        _ = await Assert.That(held.Keys.Contains(first.Key)).IsTrue();
        _ = await Assert.That(held.Charged).IsEqualTo(0);
        _ = await Assert.That(held.Effective).IsEqualTo(0);
        _ = await Assert.That(RangeOccupiedCharges.Debit(held, freeze)).IsEqualTo(1);
    }

    private static ReplicaLogRecord QuotaRecord(PreparedReplicaMutation mutation) =>
        RangeMutationCodec.Read(mutation.CanonicalPayload, new(mutation.LogIndex, mutation.Term), out _);

    private static async Task CheckChargeAsync(RangeGroupImage image, CacheKey key)
    {
        var grant = Array.Find(image.Grants, item => item.Cache == key.Namespace);
        _ = await Assert.That(grant).IsNotNull();
        _ = await Assert.That(grant!.Effective).IsEqualTo(1);
        _ = await Assert.That(grant.Charged).IsEqualTo(1);
        _ = await Assert.That(grant.Keys.Count).IsEqualTo(1);
        _ = await Assert.That(grant.Keys.Contains(key.Key)).IsTrue();
    }

    private sealed class QuotaFixture
    {
        private readonly CatalogCheckpoint _catalog;
        private readonly RangeTransferPayload _payload;
        private readonly RequestCacheAdapter<StoredValue> _local;

        internal QuotaFixture(FusedWriteHarness harness)
        {
            Plan = Source with { GroupId = RangeGroupAllocation.InitialGroupId(Cluster, 0) };
            var route = Parent with { Owner = Plan.GroupId };
            var move = Change with { Parents = [route] };
            Move = RangePartitioner.Hash("held") < RangePartitioner.Hash("gone")
                ? move with { Through = HandoffBoundary.FromKey("cache", "held"u8) }
                : move with { After = HandoffBoundary.FromKey("cache", "gone"u8) };
            var state = Catalog(new RangeDecision(Move, 6));
            var ranges = state.Ranges!;
            _catalog = state with { Ranges = ranges with { Routes = [route], Metadata = ranges.Metadata with { NamespaceQuota = new(1, 1) } } };
            var store = new NodeCache<StoredValue>(Clock, null, new AdmissionBounds { Capacity = 1, Policy = ReplacementPolicy.Fifo },
                DeadlineAuthority.CommittedRecords, (_, _) => Plan.StorageId);
            Owner = new AcorinCacheAdapter<StoredValue>(store, Clock);
            _local = new RequestCacheAdapter<StoredValue>(Owner);
            _payload = new RangeTransferPayload(new NodeCache<SlotValue>(Clock, null, (null, true)).Inventory, Owner.RawReader, harness.Cache);
            Participant = CreateParticipant();
        }

        internal FakeTimeProvider Clock { get; } = new(DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000));

        internal CatalogGroupPlan Plan { get; }

        internal RangeChange Move { get; }

        internal RangeParticipant Participant { get; }

        internal ICacheOwner<StoredValue> Owner { get; }

        internal RangeParticipant CreateParticipant() => new(Cluster, Plan.GroupId, () => _catalog, _payload,
            static (_, _) => throw new InvalidOperationException("Unexpected source activation."));

        internal async Task<IFollowerLog> OpenAsync(ReplicaGroupRegistry registry, CancellationToken token)
        {
            var log = await RangeParticipantTests.OpenAsync(registry, Plan, token);
            _ = await log.AdvanceCommitAsync(1, token);
            _ = await log.AdvanceAppliedAsync(1, token);
            _ = await Participant.RestoreAsync(log, 1, token);
            // A real leader rebuilds committed outcomes before accepting its first client mutation.
            _ = await ReplicaOutcomeRecovery.RestoreAsync(log, Clock, token, trackRoutingKey: true);
            _ = await Assert.That(log.Idempotency.OutcomesRebuilt).IsTrue();
            return log;
        }

        internal ReplicaMutationFactory Factory(Func<CacheKey, string, (bool Exists, CacheKey? Victim)>? inspect) =>
            new(_local, Plan.StorageId, 2, Clock, NullLogger.Instance)
            {
                EntryPolicy = new ReplicaEntryPolicy(Cluster, true, 3),
                RangeWriter = Participant,
                InspectGrant = inspect,
            };

        internal PreparedReplicaMutation Set(ReplicaMutationFactory factory, CacheKey key, ulong index, DateTime? deadline = null) =>
            factory.PrepareSet(Guid.CreateVersion7(Clock.GetUtcNow()).ToString("N"), key.Namespace, key.Key,
                new NodeCacheEntry<StoredValue>(StoredValue.FromInteger((long)index), 1, deadline), index);

        internal async Task<RangeGroupImage> CommitAsync(IFollowerLog log, PreparedReplicaMutation mutation, CancellationToken token)
        {
            var index = mutation.LogIndex;
            var entry = new FollowerLogEntry(index, mutation.Term, mutation.CanonicalPayload);
            var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await log.AdvanceCommitAsync(index, token);
            var applied = await Participant.ApplyMutationAsync(entry, _local, log.Idempotency, token);
            _ = await log.AdvanceAppliedAsync(index, token);
            return applied.Image;
        }
    }
}
