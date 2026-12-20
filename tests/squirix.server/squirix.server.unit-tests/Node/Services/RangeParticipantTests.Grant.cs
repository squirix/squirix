using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    /// <summary>AR33. Recover a donor after losing the debit or refusal reply, then replay settlement against a closed catalog.</summary>
    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task FreeGrantSurvivesLostReplies(bool refuse, bool compact, CancellationToken token)
    {
        using var root = new TempDirectory("grant-donor-log");
        using var data = new TempDirectory("grant-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.Inventory, harness.Physical.RawReader, harness.Cache);
        var donor = Source with { GroupId = RangeGroupAllocation.InitialGroupId(Cluster, 0) };
        var recipient = RangeGroupAllocation.InitialGroupId(Cluster, 1);
        var intent = new RangeGrantIntent(Guid.NewGuid(), "cache", donor.GroupId, recipient, refuse ? 3 : 1, 1, 1, 0, 0);
        var reservation = new RangeGrantDecision(intent, new(7, 2));
        var proof = reservation;
        var state = Catalog(new RangeDecision(Change, 6));
        var ranges = state.Ranges!;
        var metadata = ranges.Metadata with { Decisions = [], NamespaceQuota = new(4, 2) };
        var first = new HandoffLogPosition(2, 2);
        var last = new HandoffLogPosition(3, 2);
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, donor, token);
            _ = await log.AdvanceCommitAsync(1, token);
            _ = await log.AdvanceAppliedAsync(1, token);
            var participant = Participant();
            var initial = await participant.RestoreAsync(log, 1, token);
            var command = RangeGrantEffects.Prepare(initial!.Image, proof, first);
            _ = await Assert.That(command.Refused).IsEqualTo(refuse);
            _ = await Assert.That(() => RangeGrantEffects.Apply(initial, command with { Refused = !refuse })).Throws<InvalidDataException>();
            await AppendGrantAsync(log, command, token);
            var applied = participant.ApplyGrant(command);
            _ = await log.AdvanceAppliedAsync(2, token);
            _ = await Assert.That(applied.Image.Grants[0].Effective).IsEqualTo(refuse ? 2 : 1);
            if (compact)
            {
                log.BindRangeCapture(Cluster, participant.CaptureForTransfer);
                _ = await Assert.That(await log.CompactThroughAsync(2, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, donor, token);
            var participant = Participant();
            var restored = await participant.RestoreAsync(log, 2, token);
            var result = RangeGrantEffects.Result(restored!.Image, reservation);
            _ = await Assert.That(result).IsEqualTo(new RangeGrantResult(intent.Attempt, donor.GroupId, first, refuse));
            proof = proof with { Decision = new(8, 2), DonorResult = first, Aborted = refuse };
            if (!refuse)
            {
                var target = new RangeServingPrefix(new RangeGroupImage(Cluster, recipient, 1, new(1, 1), [], [], [], [])
                {
                    Quota = new RangeQuotaShare(4, 2),
                });
                var credit = RangeGrantEffects.Prepare(target.Image, proof, new(2, 3));
                var credited = RangeGrantEffects.Apply(target, RangeGrantRecord.Decode(credit.Encode()));
                var saved = new RangeServingPrefix(RangeGroupImage.Unpack(credited.Image.Pack()));
                _ = await Assert.That(saved.Image.Grants[0].Effective).IsEqualTo(3);
                _ = await Assert.That(RangeGrantEffects.Result(saved.Image, proof))
                    .IsEqualTo(new RangeGrantResult(intent.Attempt, recipient, credit.Position, false));
                _ = await Assert.That(() => RangeGrantEffects.Apply(saved, credit with { Position = new(3, 3) })).Throws<InvalidDataException>();
                proof = proof with { Credit = credit.Position, CreditedAt = 9 };
            }

            var final = RangeGrantEffects.Prepare(restored.Image, proof, last);
            await AppendGrantAsync(log, final, token);
            _ = participant.ApplyGrant(final);
            _ = await log.AdvanceAppliedAsync(3, token);
        }

        var settlement = proof;
        proof = proof with { Released = last, ClosedAt = 10 };
        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, donor, token);
        var recovered = await Participant().RestoreAsync(durable, 3, token);
        var image = RangeGroupImage.Unpack(recovered!.Image.Pack());
        _ = await Assert.That(image.Grants[0].History.Length).IsEqualTo(1);
        _ = await Assert.That(image.Grants[0].Effective).IsEqualTo(refuse ? 2 : 1);
        _ = await Assert.That(image.Grants[0].History[0].Settled).IsTrue();
        _ = await Assert.That(RangeGrantEffects.Result(image, settlement)).IsEqualTo(new RangeGrantResult(intent.Attempt, donor.GroupId, last, refuse));
        _ = await Assert.That(RangeGrantEffects.Result(image, reservation)).IsEqualTo(new RangeGrantResult(intent.Attempt, donor.GroupId, first, refuse));
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image with { Grants = [] }, Current())).IsFalse();
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, Current())).IsTrue();
        proof = proof with { DonorResult = new(2, 1) };
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, Current())).IsFalse();

        CatalogCheckpoint Current() => state with
        {
            Ranges = ranges with { Routes = [Parent with { Owner = donor.GroupId }], Metadata = metadata with { GrantDecisions = [proof] } },
        };

        RangeParticipant Participant() => new(Cluster, donor.GroupId, Current, payload,
            static (_, _) => throw new InvalidOperationException("A grant cannot activate data."));
    }

    /// <summary>A committed refusal is final even after a later deletion makes the requested units available.</summary>
    [Test]
    public async Task FreeGrantCannotSpendLiveChargeOrUpgradeRefusal()
    {
        var intent = new RangeGrantIntent(Guid.NewGuid(), "cache", Source.GroupId, Target.GroupId, 2, 1, 1, 0, 0);
        var proof = new RangeGrantDecision(intent, new(7, 2));
        var grant = new RangeGrantState("cache", 1, 4, 2, 2, 1, []);
        var image = Image(Source) with
        {
            Quota = new RangeQuotaShare(4, 2),
            Grants = [grant with { Keys = grant.Keys.Add("gone") }],
        };
        var prefix = new RangeServingPrefix(image);
        var refused = RangeGrantEffects.Prepare(image, proof, new(2, 2));
        _ = await Assert.That(refused.Refused).IsTrue();
        _ = await Assert.That(() => RangeGrantEffects.Apply(prefix, refused with { Refused = false })).Throws<InvalidDataException>();
        var earlier = RangeGrantEffects.Apply(prefix, refused);
        var removal = Removal(3);
        var freed = RangeCharges.Apply(earlier.Image, in removal, ReplicaEffectKind.Delete) with { Applied = new(3, 2) };
        var recovered = new RangeServingPrefix(RangeGroupImage.Unpack(freed.Pack()));
        _ = await Assert.That(recovered.Image.Grants[0].Charged).IsEqualTo(0);
        _ = await Assert.That(recovered.Image.Grants[0].Effective).IsEqualTo(2);
        _ = await Assert.That(RangeGrantEffects.Result(recovered.Image, proof))
            .IsEqualTo(new RangeGrantResult(intent.Attempt, Source.GroupId, refused.Position, true));
        var retry = RangeGrantEffects.Prepare(recovered.Image, proof, new(4, 3));
        _ = await Assert.That(() => RangeGrantEffects.Apply(recovered, retry)).Throws<InvalidDataException>();
        var forged = proof with { Decision = new(8, 2), DonorResult = refused.Position, Credit = new(2, 2), CreditedAt = 9 };
        var settlement = RangeGrantEffects.Prepare(recovered.Image, forged, new(4, 3));
        _ = await Assert.That(() => RangeGrantEffects.Apply(recovered, settlement)).Throws<InvalidDataException>();
    }

    /// <summary>AR33. An earlier occupied transfer can fund a debit. A later credit cannot repair a negative prefix.</summary>
    [Test]
    public async Task GrantHistoryRespectsOccupiedLogOrder()
    {
        var occupied = new RangeOccupiedMove(Guid.NewGuid(), new(2, 2), RangeTransferStep.Activate, 1);
        var move = new RangeGrantOperation(Guid.NewGuid(), Source.GroupId, 0, Target.GroupId, 0, 1, null,
            new(8, 2), null, new(3, 2), null, new(9, 2), false, new(10, 4), new(4, 2));
        var grant = new RangeGrantState("cache", 1, 1, 0, 0, 0, [move]) { Occupied = [occupied] };
        var prefix = new HandoffLogPosition(5, 2);
        var bytes = RangeGrantCheckpoint.Pack(Source.GroupId, prefix, [grant]);
        _ = await Assert.That(RangeGrantCheckpoint.Unpack(Source.GroupId, prefix, bytes)[0].Effective).IsEqualTo(0);
        foreach (var position in new[] { move.Debit!.Value, move.Applied, prefix })
        {
            var invalid = grant with { Occupied = [occupied with { Position = position }] };
            _ = await Assert.That(() => RangeGrantCheckpoint.Pack(Source.GroupId, prefix, [invalid])).Throws<InvalidDataException>();
        }
    }

    /// <summary>A keyed legacy grant cannot manufacture capacity outside the occupied handoff log.</summary>
    [Test]
    public async Task QuotaImageRejectsUnboundKeyedCredit()
    {
        var move = new RangeGrantOperation(Guid.NewGuid(), Source.GroupId, 0, Target.GroupId, 0, 1, "key",
            new(10, 2), new(1, 1), new(2, 1), new(3, 1), new(11, 2), false, new(4, 2), new(8, 3));
        var grant = new RangeGrantState("cache", 1, 1, 0, 1, 0, [move]);
        var image = Image(Target) with { Applied = new(9, 3), Quota = new RangeQuotaShare(1, 0), Grants = [grant] };
        var catalog = Catalog(new RangeDecision(Change, 6));
        var section = RangeGrantCheckpoint.Pack(Target.GroupId, image.Applied, image.Grants);
        _ = await Assert.That(RangeGrantCheckpoint.Unpack(Target.GroupId, image.Applied, section)[0].Effective).IsEqualTo(1);
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, catalog)).IsFalse();
        _ = await Assert.That(() => image.Pack()).Throws<InvalidDataException>();
        var valid = image with { Grants = [grant with { Effective = 0, History = [] }] };
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(RangeGroupImage.Unpack(valid.Pack()), catalog)).IsTrue();
    }

    /// <summary>Catalog admission must not reserve an intent that a data-group record cannot represent.</summary>
    [Test]
    public async Task GrantCatalogAndWalRejectTheSameReservedIdentities()
    {
        var intent = new RangeGrantIntent(Guid.NewGuid(), "cache", Source.GroupId, Target.GroupId, 1, 1, 1, 0, 0);
        var command = new RangeCatalogCommand(RangeCatalogAction.Grant, 6, Grant: intent);
        var record = new RangeGrantRecord(Cluster, new(intent, new(7, 2)), false, new(2, 2));
        _ = await Assert.That(command.HasShape()).IsTrue();
        _ = await Assert.That(RangeGrantRecord.Decode(record.Encode())).IsEqualTo(record);
        foreach (var invalid in new[]
        {
            intent with { Attempt = Guid.AllBitsSet },
            intent with { Donor = Guid.AllBitsSet },
            intent with { Recipient = Guid.AllBitsSet },
            intent with { DonorRevision = int.MaxValue },
            intent with { RecipientRevision = int.MaxValue },
            intent with { DonorConfiguration = ulong.MaxValue },
            intent with { RecipientConfiguration = ulong.MaxValue },
        })
        {
            _ = await Assert.That((command with { Grant = invalid }).HasShape()).IsFalse();
            var rejected = record with { Proof = record.Proof with { Intent = invalid } };
            _ = await Assert.That(() => rejected.Encode()).Throws<InvalidDataException>();
        }
    }

    private static async Task AppendGrantAsync(IFollowerLog log, RangeGrantRecord record, CancellationToken token)
    {
        var index = record.Position.Index;
        var entry = new FollowerLogEntry(index, record.Position.Term, record.Encode());
        var policy = new ReplicaEntryPolicy(Cluster, true, 3);
        _ = await Assert.That(policy.IsWellFormed(log.GroupId, entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Target.StorageId, entry)).IsFalse();
        _ = await Assert.That(ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan)).IsTrue();
        _ = await Assert.That(ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan)).IsFalse();
        _ = await Assert.That(RangeGrantRecord.Decode(entry.PayloadSpan)).IsEqualTo(record);
        var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await log.AdvanceCommitAsync(index, token);
    }
}
