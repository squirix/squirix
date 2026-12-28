using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeMutationSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies range ownership, grant accounting, and physical installation.</summary>
public sealed partial class RangeParticipantGrantTests
{
    /// <summary>Catalog admission must not reserve an intent that a data-group record cannot represent.</summary>
    [Test]
    public async Task CatalogAndWalRejectReservedGrantIds()
    {
        var intent = new RangeGrantIntent(Guid.NewGuid(), "cache", Source.GroupId, Target.GroupId, 1, 1, 1, 0, 0);
        var command = new RangeCatalogCommand(RangeCatalogAction.Grant, 6, Grant: intent);
        var record = new RangeGrantRecord(ClusterId, new RangeGrantDecision(intent, new HandoffLogPosition(7, 2)), false, new HandoffLogPosition(2, 2));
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
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(rejected, static input => input.Encode());
        }
    }

    /// <summary>Recover a donor after losing the debit or refusal reply, then replay settlement against a closed catalog.</summary>
    /// <param name="refuse">Whether to refuse the grant request.</param>
    /// <param name="compact">Whether to compact before recovery.</param>
    /// <param name="token">Cancels the scenario.</param>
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
        var payload = new RangeTransferPayload(new NodeCache<SlotValue>(harness.Clock, null, (null, true)).RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var donor = Source with { GroupId = RangeGroupAllocation.InitialGroupId(ClusterId, 0) };
        var recipient = RangeGroupAllocation.InitialGroupId(ClusterId, 1);
        var intent = new RangeGrantIntent(Guid.NewGuid(), "cache", donor.GroupId, recipient, refuse ? 3 : 1, 1, 1, 0, 0);
        var reservation = new RangeGrantDecision(intent, new HandoffLogPosition(7, 2));
        var proof = reservation;
        var state = Catalog(new RangeDecision(Change, 6));
        var ranges = state.Ranges!;
        var metadata = ranges.Metadata with { Decisions = [], NamespaceQuota = new RangeNamespaceQuota(4, 2) };
        var first = new HandoffLogPosition(2, 2);
        var last = new HandoffLogPosition(3, 2);
        await GrantChecks.ReserveGrantAsync(root, donor, Participant, proof, (refuse, compact), token);

        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, donor, token);
            var participant = Participant();
            var restored = await participant.RestoreAsync(log, 2, token);
            _ = await Assert.That(RangeGrantEffects.Result(restored!.Image, reservation)).IsEqualTo(new RangeGrantResult(intent.Attempt, donor.GroupId, first, refuse));
            proof = proof with { Decision = new HandoffLogPosition(8, 2), DonorResult = first, Aborted = refuse };
            if (!refuse)
                proof = await GrantChecks.CreditAsync(recipient, proof, intent);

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
        await GrantChecks.VerifyGrantAsync(image, settlement, reservation, (intent.Attempt, donor.GroupId, refuse), Current());
        proof = proof with { DonorResult = new HandoffLogPosition(2, 1) };
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, Current())).IsFalse();
        return;

        CatalogCheckpoint Current()
        {
            return state with { Ranges = ranges with { Routes = [Parent with { Owner = donor.GroupId }], Metadata = metadata with { GrantDecisions = [proof] } } };
        }

        RangeParticipant Participant()
        {
            return new RangeParticipant(ClusterId, donor.GroupId, Current, payload, static (_, _) => throw new InvalidOperationException("A grant cannot activate data."));
        }
    }

    /// <summary>A committed refusal is final even after a later deletion makes the requested units available.</summary>
    [Test]
    public async Task GrantCannotSpendLiveChargeOrUndoRefusal()
    {
        var intent = new RangeGrantIntent(Guid.NewGuid(), "cache", Source.GroupId, Target.GroupId, 2, 1, 1, 0, 0);
        var proof = new RangeGrantDecision(intent, new HandoffLogPosition(7, 2));
        var grant = new RangeGrantState("cache", 1, 4, 2, 2, 1, []);
        var image = Image(Source) with
        {
            Quota = new RangeQuotaShare(4, 2),
            Grants = [grant with { Keys = grant.Keys.Add("gone") }],
        };
        var prefix = new RangeServingPrefix(image);
        var refused = RangeGrantEffects.Prepare(image, proof, new HandoffLogPosition(2, 2));
        _ = await Assert.That(refused.Refused).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (prefix, refused),
            static input => RangeGrantEffects.Apply(input.prefix, input.refused with { Refused = false }));
        var earlier = RangeGrantEffects.Apply(prefix, refused);
        var removal = Removal(3);
        var freed = RangeCharges.Apply(earlier.Image, in removal, ReplicaEffectKind.Delete) with { Applied = new HandoffLogPosition(3, 2) };
        var recovered = new RangeServingPrefix(RangeGroupImage.Unpack(freed.Pack()));
        _ = await Assert.That(recovered.Image.Grants[0].Charged).IsEqualTo(0);
        _ = await Assert.That(recovered.Image.Grants[0].Effective).IsEqualTo(2);
        _ = await Assert.That(RangeGrantEffects.Result(recovered.Image, proof)).IsEqualTo(new RangeGrantResult(intent.Attempt, Source.GroupId, refused.Position, true));
        var retry = RangeGrantEffects.Prepare(recovered.Image, proof, new HandoffLogPosition(4, 3));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((recovered, retry), static input => RangeGrantEffects.Apply(input.recovered, input.retry));
        var forged = proof with { Decision = new HandoffLogPosition(8, 2), DonorResult = refused.Position, Credit = new HandoffLogPosition(2, 2), CreditedAt = 9 };
        var settlement = RangeGrantEffects.Prepare(recovered.Image, forged, new HandoffLogPosition(4, 3));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((recovered, settlement), static input => RangeGrantEffects.Apply(input.recovered, input.settlement));
    }

    /// <summary>An earlier occupied transfer can fund a debit. A later credit cannot repair a negative prefix.</summary>
    [Test]
    public async Task GrantHistoryRespectsOccupiedLogOrder()
    {
        var occupied = new RangeOccupiedMove(Guid.NewGuid(), new HandoffLogPosition(2, 2), RangeTransferStep.Activate, 1);
        var move = new RangeGrantOperation(
            Guid.NewGuid(),
            Source.GroupId,
            0,
            Target.GroupId,
            0,
            1,
            null,
            new HandoffLogPosition(8, 2),
            null,
            new HandoffLogPosition(3, 2),
            null,
            new HandoffLogPosition(9, 2),
            false,
            new HandoffLogPosition(10, 4),
            new HandoffLogPosition(4, 2));
        var grant = new RangeGrantState("cache", 1, 1, 0, 0, 0, [move]) { Occupied = [occupied] };
        var prefix = new HandoffLogPosition(5, 2);
        var bytes = RangeGrantCheckpoint.Pack(Source.GroupId, prefix, [grant]);
        _ = await Assert.That(RangeGrantCheckpoint.Unpack(Source.GroupId, prefix, bytes)[0].Effective).IsEqualTo(0);
        foreach (var position in new[] { move.Debit!.Value, move.Applied, prefix })
        {
            var invalid = grant with { Occupied = [occupied with { Position = position }] };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((prefix, invalid), static input => RangeGrantCheckpoint.Pack(Source.GroupId, input.prefix, [input.invalid]));
        }
    }

    /// <summary>A keyed legacy grant cannot manufacture capacity outside the occupied handoff log.</summary>
    [Test]
    public async Task QuotaImageRejectsUnboundKeyedCredit()
    {
        var move = new RangeGrantOperation(
            Guid.NewGuid(),
            Source.GroupId,
            0,
            Target.GroupId,
            0,
            1,
            "key",
            new HandoffLogPosition(10, 2),
            new HandoffLogPosition(1, 1),
            new HandoffLogPosition(2, 1),
            new HandoffLogPosition(3, 1),
            new HandoffLogPosition(11, 2),
            false,
            new HandoffLogPosition(4, 2),
            new HandoffLogPosition(8, 3));
        var grant = new RangeGrantState("cache", 1, 1, 0, 1, 0, [move]);
        var image = Image(Target) with { Applied = new HandoffLogPosition(9, 3), Quota = new RangeQuotaShare(1, 0), Grants = [grant] };
        var catalog = Catalog(new RangeDecision(Change, 6));
        var section = RangeGrantCheckpoint.Pack(Target.GroupId, image.Applied, image.Grants);
        _ = await Assert.That(RangeGrantCheckpoint.Unpack(Target.GroupId, image.Applied, section)[0].Effective).IsEqualTo(1);
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, catalog)).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(image, static input => input.Pack());
        var valid = image with { Grants = [grant with { Effective = 0, History = [] }] };
        _ = await Assert.That(RangeGrantEffects.MatchesCatalog(RangeGroupImage.Unpack(valid.Pack()), catalog)).IsTrue();
    }

    private static async Task AppendGrantAsync(IFollowerLog log, RangeGrantRecord record, CancellationToken token)
    {
        var index = record.Position.Index;
        var entry = new FollowerLogEntry(index, record.Position.Term, record.Encode());
        var policy = new ReplicaEntryPolicy(ClusterId, true, 3);
        _ = await Assert.That(policy.IsWellFormed(log.GroupId, in entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Target.StorageId, in entry)).IsFalse();
        _ = await Assert.That(ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan)).IsTrue();
        _ = await Assert.That(ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan)).IsFalse();
        _ = await Assert.That(RangeGrantRecord.Decode(entry.PayloadSpan)).IsEqualTo(record);
        var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await log.AdvanceCommitAsync(index, token);
    }

    private static class GrantChecks
    {
        internal static async Task<RangeGrantDecision> CreditAsync(Guid recipient, RangeGrantDecision proof, RangeGrantIntent intent)
        {
            var target = new RangeServingPrefix(
                new RangeGroupImage(ClusterId, recipient, 1, new HandoffLogPosition(1, 1), [], [], [], [])
                {
                    Quota = new RangeQuotaShare(4, 2),
                });
            var credit = RangeGrantEffects.Prepare(target.Image, proof, new HandoffLogPosition(2, 3));
            var credited = RangeGrantEffects.Apply(target, RangeGrantRecord.Decode(credit.Encode()));
            var saved = new RangeServingPrefix(RangeGroupImage.Unpack(credited.Image.Pack()));
            _ = await Assert.That(saved.Image.Grants[0].Effective).IsEqualTo(3);
            _ = await Assert.That(RangeGrantEffects.Result(saved.Image, proof)).IsEqualTo(new RangeGrantResult(intent.Attempt, recipient, credit.Position, false));
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
                (saved, credit),
                static input => RangeGrantEffects.Apply(input.saved, input.credit with { Position = new HandoffLogPosition(3, 3) }));
            return proof with { Credit = credit.Position, CreditedAt = 9 };
        }

        internal static async Task ReserveGrantAsync(
            string root,
            CatalogGroupPlan donor,
            Func<RangeParticipant> create,
            RangeGrantDecision proof,
            (bool Refuse, bool Compact) options,
            CancellationToken token)
        {
            var first = new HandoffLogPosition(2, 2);
            var (refuse, compact) = options;
            await using var registry = Registry(root);
            var log = await OpenAsync(registry, donor, token);
            _ = await log.AdvanceCommitAsync(1, token);
            _ = await log.AdvanceAppliedAsync(1, token);
            var participant = create();
            var initial = await participant.RestoreAsync(log, 1, token);
            var command = RangeGrantEffects.Prepare(initial!.Image, proof, first);
            _ = await Assert.That(command.Refused).IsEqualTo(refuse);
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
                (initial, command, refuse),
                static input => RangeGrantEffects.Apply(input.initial, input.command with { Refused = !input.refuse }));
            await AppendGrantAsync(log, command, token);
            var applied = participant.ApplyGrant(command);
            _ = await log.AdvanceAppliedAsync(2, token);
            _ = await Assert.That(applied.Image.Grants[0].Effective).IsEqualTo(refuse ? 2 : 1);
            if (compact)
            {
                log.BindRangeCapture(ClusterId, participant.CaptureForTransfer);
                _ = await Assert.That(await log.CompactThroughAsync(2, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        internal static async Task VerifyGrantAsync(
            RangeGroupImage image,
            RangeGrantDecision settlement,
            RangeGrantDecision reservation,
            (Guid Attempt, Guid Donor, bool Refuse) request,
            CatalogCheckpoint current)
        {
            var ranges = current.Ranges!;
            var checkpoint = RangeCatalogCodec.Pack(ranges, [], int.MaxValue);
            var restored = RangeCatalogCodec.Read(checkpoint, ranges.Routes.Length, ranges.Revision, out var consumed);
            _ = await Assert.That(consumed).IsEqualTo(checkpoint.Length);
            _ = await Assert.That(restored.Metadata.GrantDecisions.Length).IsEqualTo(1);
            _ = await Assert.That(restored.Metadata.GrantDecisions[0]).IsEqualTo(ranges.Metadata.GrantDecisions[0]);
            _ = await Assert.That(restored.Metadata.NamespaceQuota).IsEqualTo(ranges.Metadata.NamespaceQuota);
            _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, current with { Ranges = restored })).IsTrue();
            var first = new HandoffLogPosition(2, 2);
            var last = new HandoffLogPosition(3, 2);
            _ = await Assert.That(image.Grants[0].History.Length).IsEqualTo(1);
            _ = await Assert.That(image.Grants[0].Effective).IsEqualTo(request.Refuse ? 2 : 1);
            _ = await Assert.That(image.Grants[0].History[0].Settled).IsTrue();
            _ = await Assert.That(RangeGrantEffects.Result(image, settlement)).IsEqualTo(new RangeGrantResult(request.Attempt, request.Donor, last, request.Refuse));
            _ = await Assert.That(RangeGrantEffects.Result(image, reservation)).IsEqualTo(new RangeGrantResult(request.Attempt, request.Donor, first, request.Refuse));
            _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image with { Grants = [] }, current)).IsFalse();
            _ = await Assert.That(RangeGrantEffects.MatchesCatalog(image, current)).IsTrue();
        }
    }
}
