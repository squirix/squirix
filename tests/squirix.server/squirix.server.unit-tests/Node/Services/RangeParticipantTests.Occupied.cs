using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    [Test]
    public async Task EmptyActivationCannotCreditAnOccupiedUnitDuringRecovery()
    {
        var seal = new RangeTransferRecord(Identity, new(2, 2), RangeTransferStep.Seal, Cut, 0,
            ReplicaTargetStageDigest.Empty, Seal: new(2, 2));
        var activate = seal with { Position = new(3, 2), Step = RangeTransferStep.Activate, Decision = new(8, 3) };
        var grant = new RangeGrantState("cache", 1, 1, 0, 0, 0, []);
        var snapshot = Image(Target) with
        {
            Applied = activate.Position, History = [seal.Encode(), activate.Encode()],
            Quota = new(1, 0), Grants = [grant],
        };
        var restored = RangeGroupImage.Unpack(snapshot.Pack());
        _ = await Assert.That(restored.Grants[0].Effective).IsEqualTo(0);

        // The balance alone reconciles. Only the matching activation proves no key was transferred.
        var credit = new RangeOccupiedMove(Identity.Attempt, activate.Position, RangeTransferStep.Activate, 1);
        var bytes = RangeGrantCheckpoint.Pack(restored.Group, restored.Applied, [grant with { Effective = 1, Occupied = [credit] }]);
        var inconsistent = restored with { Grants = RangeGrantCheckpoint.Unpack(restored.Group, restored.Applied, bytes) };
        _ = await Assert.That(() => inconsistent.Restore()).Throws<InvalidDataException>();
    }

    [Test]
    [Arguments(1)]
    [Arguments(3)]
    [Arguments(101)]
    public async Task OccupiedDebitFollowsTheFenceAcrossRecovery(int limit)
    {
        var occupied = new RangeGrantState("cache", 1, limit, limit, limit, 1, []);
        occupied = occupied with { Keys = occupied.Keys.Add("tenant{tag}") };
        var source = Image(Source) with
        {
            Applied = Cut, History = [Freeze.Encode()], Quota = new(limit, limit), Grants = [occupied],
        };
        var debited = RangeOccupiedCharges.Source(source, Freeze);
        var recovered = RangeGroupImage.Unpack(debited.Pack());
        _ = await Assert.That(recovered.Grants[0].Effective).IsEqualTo(limit - 1);
        _ = await Assert.That(recovered.Grants[0].Charged).IsEqualTo(0);
        _ = await Assert.That(RangeOccupiedCharges.Debit(recovered.Grants[0], Freeze)).IsEqualTo(1);
        _ = await Assert.That(() => RangeOccupiedCharges.Source(recovered, Freeze)).Throws<InvalidDataException>();

        var release = Freeze with { Step = RangeTransferStep.ReleaseFence, Position = new(3, 3), Decision = new(8, 3) };
        var refund = RangeOccupiedCharges.Source(recovered with
        {
            Applied = release.Position, History = [Freeze.Encode(), release.Encode()],
        }, release);
        var reopened = RangeGroupImage.Unpack(refund.Pack());
        _ = await Assert.That(reopened.Grants[0].Effective).IsEqualTo(limit);
        _ = await Assert.That(reopened.Grants[0].Charged).IsEqualTo(1);
        _ = await Assert.That(reopened.Grants[0].Keys.Contains("tenant{tag}")).IsTrue();
        _ = await Assert.That(() => RangeOccupiedCharges.Source(reopened, release)).Throws<InvalidDataException>();

        var bytes = "sealed"u8.ToArray();
        var chunk = new RangeTransferRecord(Identity, new(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var seal = new RangeTransferRecord(Identity, new(3, 2), RangeTransferStep.Seal, Cut, 1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest), Seal: new(3, 2));
        var activate = seal with { Position = new(4, 3), Step = RangeTransferStep.Activate, Decision = new(8, 3) };
        var target = Image(Target) with
        {
            Applied = activate.Position, History = [chunk.Encode(), seal.Encode(), activate.Encode()],
            Quota = new(limit, 0), Grants = [],
        };
        var payload = new RangeTransferPayloadResult([], recovered.Floors, [RangeFreezeGrant.Project(recovered.Grants[0], Freeze)]);
        _ = await Assert.That(() => RangePayloadEffects.Import(target, activate, payload)).Throws<InvalidDataException>();
        payload.Entries.Add("cache", ["tenant{tag}"]);
        var credited = RangePayloadEffects.Import(target, activate, payload);
        var restored = RangeGroupImage.Unpack(credited.Pack());
        _ = await Assert.That(restored.Grants[0].Charged).IsEqualTo(1);
        _ = await Assert.That(restored.Grants[0].Effective + recovered.Grants[0].Effective).IsEqualTo(limit);
        _ = await Assert.That(() => RangePayloadEffects.Import(restored, activate, payload)).Throws<InvalidDataException>();
        var retire = Freeze with
        {
            Position = new(3, 3), Step = RangeTransferStep.Retire, Seal = seal.Seal, Decision = activate.Decision, Publication = new(10, 3),
        };
        var retired = RangeOccupiedCharges.Source(recovered with
        {
            Applied = retire.Position, Owned = [], History = [Freeze.Encode(), retire.Encode()],
        }, retire);
        var cleaned = RangeGroupImage.Unpack(retired.Pack());
        _ = await Assert.That(cleaned.Grants[0].Keys.Count).IsEqualTo(0);
        _ = await Assert.That(cleaned.Grants[0].Effective + restored.Grants[0].Effective).IsEqualTo(limit);
    }
}
