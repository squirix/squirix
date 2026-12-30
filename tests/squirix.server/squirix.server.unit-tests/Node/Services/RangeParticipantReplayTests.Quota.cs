using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeReplaySetup;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantReplayTests
{
    /// <summary>A grant cannot pay for an insertion with an absent, foreign or already frozen victim.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task QuotaRejectsInvalidOrFrozenVictims(CancellationToken token)
    {
        using var root = new TempDirectory("quota-fence");
        using var data = new TempDirectory("quota-fence-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var fixture = new QuotaFixture(new FusedWriteHarness(data, journal));
        await using var registry = Registry(root);
        var log = await fixture.OpenGroupAsync(registry, token);
        var first = new CacheKey("cache", "held");
        var incoming = new CacheKey("cache", "gone");
        var factory = fixture.Factory(fixture.Owner.InspectGrant);
        var applied = await fixture.CommitAsync(log, fixture.Set(factory, first, 2), token);
        await CheckChargeAsync(applied, first);
        await VerifyCapacityAsync(applied, incoming, fixture);
        foreach (var candidate in new CacheKey?[] { null, first with { Namespace = "other" }, new("cache", "unknown") })
            RejectVictim(fixture, incoming, candidate);

        _ = NodeExceptionAssert.For<ServerCallException>().Throws((fixture, incoming), static input => input.fixture.Set(input.fixture.Factory(null), input.incoming, 3));
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(
            (fixture, incoming),
            static input => input.fixture.Set(input.fixture.Factory(static (_, _) => (true, null)), input.incoming, 3));
        var next = fixture.Set(factory, incoming, 3);
        var record = QuotaRecord(next);
        _ = await Assert.That(record.EvictedKey).IsEqualTo(first.Key);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (fixture, record),
            static input => input.fixture.Participant.PrepareMutation(input.record with { EvictedKey = null }));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (fixture, record),
            static input => input.fixture.Participant.PrepareMutation(input.record with { EvictedKey = "unknown" }));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (applied, record),
            static input => RangeCharges.Apply(input.applied, input.record with { EvictedKey = null }, ReplicaEffectKind.Upsert));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (applied, record),
            static input => RangeCharges.Apply(input.applied, input.record with { EvictedKey = "unknown" }, ReplicaEffectKind.Upsert));

        var cut = new HandoffLogPosition(3, 2);
        var freeze = Freeze with { Identity = RangeHandoffProof.Identity(ClusterId, fixture.Move), Position = cut, Freeze = cut };
        await AppendAsync(log, freeze, token);
        var fenced = await fixture.Participant.ApplyAsync(freeze, token);
        _ = await log.AdvanceAppliedAsync(3, token);
        _ = await Assert.That(fenced.Covers(ClusterId, 3, 1, 2, incoming.Namespace, incoming.Key)).IsTrue();
        _ = await Assert.That(fenced.Covers(ClusterId, 3, 1, 2, first.Namespace, first.Key)).IsFalse();
        _ = NodeExceptionAssert.For<ServerCallException>().Throws((fixture, factory, incoming), static input => input.fixture.Set(input.factory, input.incoming, 4));

        // Revalidate a decision prepared before the transfer froze its victim.
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(
            (fixture, record),
            static input => input.fixture.Participant.PrepareMutation(in input.record));
        _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(3UL);
        _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(first, token)!.Value.Integer).IsEqualTo(2L);
        _ = await Assert.That(fixture.Owner.RawReader.GetEntryRaw(incoming, token)).IsNull();

        await CheckFrozenAsync(fenced.Image, first, freeze);
    }

    /// <summary>Reconstruct the same charges from the WAL and from a compacted range image plus its suffix.</summary>
    /// <param name="compact">Whether to compact before recovery.</param>
    /// <param name="token">Cancels the scenario.</param>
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
        var other = first with { Namespace = "other" };
        var incoming = new CacheKey("cache", "gone");
        var deadline = fixture.Clock.GetUtcNow().UtcDateTime.AddSeconds(1);
        await using (var registry = Registry(root))
        {
            var log = await fixture.OpenGroupAsync(registry, token);
            var factory = await CommitChargesAsync(log, fixture, (first, other), deadline, token);
            if (compact)
            {
                log.BindRangeCapture(ClusterId, fixture.Participant.Capture);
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
        _ = await ReplicaOutcomeRecovery.RestoreAsync(durable, fixture.Clock, token, true);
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

    private static async Task CheckFrozenAsync(RangeGroupImage image, CacheKey first, RangeTransferRecord freeze)
    {
        // The physical key stays pinned. Its unit is in transit, unavailable for replacement at the donor.
        var held = Array.Find(image.Grants, grant => string.Equals(grant.Cache, first.Namespace, StringComparison.Ordinal))!;
        _ = await Assert.That(held.Keys.Count).IsEqualTo(1);
        _ = await Assert.That(held.Keys.Contains(first.Key)).IsTrue();
        _ = await Assert.That(held.Charged).IsEqualTo(0);
        _ = await Assert.That(held.Effective).IsEqualTo(0);
        _ = await Assert.That(RangeOccupiedCharges.Debit(held, freeze)).IsEqualTo(1);
    }

    private static async Task CheckChargeAsync(RangeGroupImage image, CacheKey key)
    {
        var grant = await Assert.That(Array.Find(image.Grants, item => string.Equals(item.Cache, key.Namespace, StringComparison.Ordinal))).IsNotNull();
        _ = await Assert.That(grant.Effective).IsEqualTo(1);
        _ = await Assert.That(grant.Charged).IsEqualTo(1);
        _ = await Assert.That(grant.Keys.Count).IsEqualTo(1);
        _ = await Assert.That(grant.Keys.Contains(key.Key)).IsTrue();
    }

    private static async Task<ReplicaMutationFactory> CommitChargesAsync(
        IFollowerLog log,
        QuotaFixture fixture,
        (CacheKey First, CacheKey Other) keys,
        DateTime deadline,
        CancellationToken token)
    {
        var (first, other) = keys;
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
        return factory;
    }

    private static ReplicaLogRecord QuotaRecord(PreparedReplicaMutation mutation) => RangeMutationCodec.Read(
        mutation.CanonicalPayload,
        new HandoffLogPosition(mutation.LogIndex, mutation.Term),
        out _);

    private static void RejectVictim(QuotaFixture fixture, CacheKey incoming, CacheKey? candidate)
    {
        var wrong = fixture.Factory((_, _) => (false, candidate));
        _ = NodeExceptionAssert.For<ServerCallException>().Throws((fixture, wrong, incoming), static input => input.fixture.Set(input.wrong, input.incoming, 3));
    }

    private static async Task VerifyCapacityAsync(RangeGroupImage applied, CacheKey incoming, QuotaFixture fixture)
    {
        _ = NodeExceptionAssert.For<ServerCallException>().Throws(
            (applied, incoming, fixture),
            static input => RangeCharges.Select(input.applied with { Quota = null }, input.incoming, input.fixture.Owner.InspectGrant));
        var empty = applied with { Quota = new RangeQuotaShare(1, 0), Grants = [] };
        var local = NodeExceptionAssert.For<ServerCallException>().Throws(
            (empty, incoming),
            static input => RangeCharges.Select(input.empty, input.incoming, static (_, _) => (false, null)));
        _ = await Assert.That(local.Message).IsEqualTo("range_namespace_grant_exhausted");
        _ = await Assert.That(local.RefusedBeforeAppend).IsTrue();
        var full = NodeExceptionAssert.For<ServerCallException>().Throws(
            (applied, incoming),
            static input => RangeCharges.Select(input.applied, input.incoming, static (_, _) => (false, null)));
        _ = await Assert.That(full.Message).IsEqualTo("range_namespace_capacity_exhausted");
        _ = await Assert.That(full.RefusedBeforeAppend).IsTrue();
    }
}
