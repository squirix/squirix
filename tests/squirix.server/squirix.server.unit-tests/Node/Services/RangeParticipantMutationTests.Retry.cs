using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeMutationSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantMutationTests
{
    /// <summary>AR17. The committed cutoff survives a cold restart without consulting the recovery clock.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task ReceiptCollectionReplaysFromDurableLog(CancellationToken token)
    {
        using var root = new TempDirectory("range-collection-log");
        using var data = new TempDirectory("range-collection-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var mutation = Removal(2);
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        var item = new RangeRetryRecord(ClusterId, Source.GroupId, 1, new HandoffLogPosition(3, 2), receipt.ResolvedUtc!.Value.Ticks);
        var entry = new FollowerLogEntry(3, 2, item.Encode());
        var policy = new ReplicaEntryPolicy(ClusterId, true, 3);
        _ = await Assert.That(policy.IsWellFormed(Source.StorageId, in entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Target.StorageId, in entry)).IsFalse();
        _ = await Assert.That(policy.IsWellFormed(Source.StorageId, new FollowerLogEntry(3, 3, item.Encode()))).IsFalse();
        _ = await Assert.That(ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan)).IsFalse();
        _ = await Assert.That(ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan)).IsTrue();
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            _ = await Assert.That(await TryAppendAsync(registry, new RangeMutationCodec(ClusterId, Parent, 1), mutation, token)).IsTrue();
            _ = await log.AdvanceCommitAsync(2, token);
            _ = await log.AdvanceAppliedAsync(2, token);
            var request = new FollowerLogAppendRequest("b", 2, 2, 2, 2, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await log.AdvanceCommitAsync(3, token);
            _ = await log.AdvanceAppliedAsync(3, token);
        }

        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, Source, token);
        var current = await MutationParticipant(harness).RestoreAsync(durable, 3, token);
        var image = RangeGroupImage.Unpack(current!.Image.Pack());
        _ = await Assert.That(image.Applied).IsEqualTo(item.Position);
        _ = await Assert.That(image.Receipts.Length).IsEqualTo(0);
        _ = await Assert.That(image.Floors[0].Issued).IsEqualTo(RangeRejectionFloor.IssuedAt(receipt.OperationId));
        _ = await Assert.That(RangeRejectionFloor.Allows(image.Floors, RangePartitioner.Hash("gone"), receipt.OperationId)).IsFalse();
    }

    /// <summary>The collected identity and its neighbors survive compaction, installation and restart.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task CollectedFloorSurvivesInstallation(CancellationToken token)
    {
        using var sender = new TempDirectory("floor-source");
        using var receiver = new TempDirectory("floor-target");
        var mutation = Removal(2);
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        var hash = RangePartitioner.Hash("gone");
        using var data = new TempDirectory("floor-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var seed = Image(Source) with
        {
            Floors = [new RangeRejectionFloor(0, hash, 4), new RangeRejectionFloor(hash, (UInt128)hash + 1, 4), new RangeRejectionFloor(hash + 1, Parent.End, 4)],
        };
        var collect = new RangeRetryRecord(ClusterId, Source.GroupId, 1, new HandoffLogPosition(3, 2), receipt.ResolvedUtc!.Value.Ticks);
        var snapshot = await CaptureFloorAsync(sender, seed, mutation, collect, harness, token);

        await using (var registry = Registry(receiver))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            var leader = new StateInstallLeader(3, "b", true) { EffectiveVoting = snapshot.VotingConfiguration };
            _ = await Assert.That(await log.BeginStateInstallAsync(
                leader,
                3,
                snapshot.TopologyFingerprint,
                snapshot.ConfigurationGeneration,
                snapshot,
                token)).IsNull();
            _ = await Assert.That((await log.CompleteStateInstallAsync(snapshot, leader, token)).Success).IsTrue();
            await VerifyAsync(log);
        }

        await using var reopened = Registry(receiver);
        await VerifyAsync(await OpenAsync(reopened, Source, token));
        return;

        async Task VerifyAsync(IFollowerLog log)
        {
            var restored = (await log.ReadRangeImageAsync(token))!;
            _ = await Assert.That(restored.Applied).IsEqualTo(collect.Position);
            _ = await Assert.That(restored.Receipts.Length).IsEqualTo(0);
            _ = await Assert.That(restored.Floors.Length).IsEqualTo(3);
            _ = await Assert.That(restored.Floors[0]).IsEqualTo(seed.Floors[0]);
            _ = await Assert.That(restored.Floors[2]).IsEqualTo(seed.Floors[2]);
            _ = await Assert.That(restored.Floors[1].Issued).IsEqualTo(RangeRejectionFloor.IssuedAt(receipt.OperationId));
            _ = await Assert.That(RangeRejectionFloor.Allows(restored.Floors, hash, receipt.OperationId)).IsFalse();
            _ = await Assert.That(RangeRejectionFloor.Allows(restored.Floors, hash - 1, receipt.OperationId)).IsTrue();
            _ = await Assert.That(RangeRejectionFloor.Allows(restored.Floors, hash + 1, receipt.OperationId)).IsTrue();
        }
    }

    /// <summary>Small collections share a round without advancing a floor before the replicated cutoff.</summary>
    [Test]
    public async Task OrdinaryWritesBatchOnlyEligibleReceipts()
    {
        var receipts = new GroupIdempotencyRecord[8];
        for (var i = 0; i < receipts.Length; i++)
        {
            var mutation = Removal(ulong.CreateChecked(i) + 2);
            receipts[i] = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        }

        var receipt = receipts[0];
        var cutoff = receipt.ResolvedUtc!.Value.Ticks;

        var later = receipts[^1] with { ResolvedUtc = receipt.ResolvedUtc.Value.AddTicks(1) };
        var image = Image(Source) with { Applied = new HandoffLogPosition(9, 2), Receipts = [.. receipts[..^1], later] };
        var replay = image.Restore();
        var used = RangeReceiptBudget.Of(image.Receipts);
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, cutoff, ordinaryWrite: used)).IsFalse();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, cutoff + 1, ordinaryWrite: used)).IsTrue();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, cutoff)).IsTrue();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, cutoff, ordinaryWrite: used with { Bytes = RangeReceiptBudget.MaximumBytes })).IsTrue();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, cutoff, ordinaryWrite: used with { Count = RangeReceiptBudget.MaximumCount })).IsTrue();

        var single = image with { Receipts = [receipt] };
        var one = single.Restore();
        var due = cutoff + (5 * TimeSpan.TicksPerSecond);
        _ = await Assert.That(RangeRetryCollection.HasEligible(single, one, due - 1, ordinaryWrite: used)).IsFalse();
        _ = await Assert.That(RangeRetryCollection.HasEligible(single, one, due, ordinaryWrite: used)).IsTrue();
        _ = await Assert.That(RangeRetryCollection.HasEligible(single, one, cutoff - 1)).IsFalse();
    }

    /// <summary>AR17. A canonical multi-key anchor retains its exact result until collection, even across a clock rollback.</summary>
    [Test]
    public async Task MultiKeyRetryRespectsMergedFloor()
    {
        var now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var keys = ReplicaAtomicRemove.ValidateKeys(["omega", "alpha", "omega"]);
        var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
        var mutation = Removal(2);
        var fingerprint = ReplicaOperationFingerprints.RemoveMany(mutation.OperationId, "cache", keys, encoded);
        var atomic = mutation with
        {
            OperationFingerprint = fingerprint,
            KeyPayload = System.Text.Encoding.UTF8.GetBytes("alpha"),
            MutationKind = ReplicaAtomicRemove.Kind,
            MutationPayload = encoded,
            OutcomePayload = ReplicaAtomicRemove.EncodeRemoved(2),
            RangeFramed = true,
        };
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in atomic, true);
        var later = receipt with
        {
            OperationId = Guid.CreateVersion7(now.AddMilliseconds(1)).ToString("N"),
            LogIndex = 3,
            ResolvedUtc = now.AddSeconds(1).UtcDateTime,
        };
        var a = RangePartitioner.Hash(keys[0]);
        var b = RangePartitioner.Hash(keys[1]);
        var boundary = Math.Max(a, b);
        var image = Image(Source) with
        {
            Applied = new HandoffLogPosition(3, 2),
            Receipts = [receipt, later],
            Floors = [new RangeRejectionFloor(0, boundary, 4), new RangeRejectionFloor(boundary, Parent.End, 7)],
        };
        var replay = image.Restore();
        var retry = Retry(keys[0], receipt.OperationId, fingerprint);
        _ = await Assert.That(retry.LookupRange(image, now.AddDays(1), out var prior)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(prior.OutcomePayload.Span.SequenceEqual(atomic.OutcomePayload.Span)).IsTrue();
        _ = await Assert.That(Retry(keys[0], receipt.OperationId, [3]).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
        var item = new RangeRetryRecord(ClusterId, Source.GroupId, 1, new HandoffLogPosition(4, 2), now.UtcTicks);
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, now.UtcTicks - 1)).IsFalse();

        var clock = new WallSteppedClock(now.AddHours(1));
        var table = new GroupIdempotencyState(10, TimeSpan.FromDays(1), clock);
        table.MarkOutcomesRebuilt();
        table.RecordCommittedOutcome(in receipt);
        table.RecordCommittedOutcome(in later);
        _ = await Assert.That(table.ExportResolved(out _).Count).IsEqualTo(2);
        var next = RangeGroupImage.Unpack(RangeRetryCollection.Apply(image, replay, item, table).Pack());
        clock.StepWallClock(TimeSpan.FromHours(-1));
        _ = await Assert.That(table.ExportResolved(out _).Count).IsEqualTo(1);
        _ = await Assert.That(next.Receipts.Length).IsEqualTo(1);
        _ = await Assert.That(next.Receipts[0].OperationId).IsEqualTo(later.OperationId);
        _ = await Assert.That(retry.LookupRange(next, clock.GetUtcNow(), out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        var unrelated = Retry(keys[1], Guid.CreateVersion7(now).ToString("N"), fingerprint);
        _ = await Assert.That(unrelated.LookupRange(next, clock.GetUtcNow(), out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(next.Floors[a < b ? 0 : 1].Issued).IsEqualTo(now.ToUnixTimeMilliseconds());
        _ = await Assert.That(next.Floors[a < b ? 1 : 0]).IsEqualTo(image.Floors[a < b ? 1 : 0]);
        _ = await Assert.That(image.Floors[0].Issued).IsEqualTo(4L);
        _ = await Assert.That(image.Floors[1].Issued).IsEqualTo(7L);
    }

    /// <summary>AR17. Retiring a receipt prunes only its own outcome, even when recovery has already rebuilt a later suffix.</summary>
    /// <param name="later">Whether the outcome belongs to a later operation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RetirementOnlyForgetsMatchingOutcome(bool later)
    {
        var mutation = Removal(2);
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        var freeze = Freeze with { Position = new HandoffLogPosition(3, 2), Freeze = new HandoffLogPosition(3, 2) };
        var retire = freeze with
        {
            Step = RangeTransferStep.Retire,
            Position = new HandoffLogPosition(4, 2),
            Seal = new HandoffLogPosition(3, 2),
            Decision = new HandoffLogPosition(8, 3),
            Publication = new HandoffLogPosition(9, 3),
        };
        var image = Image(Source) with
        {
            Applied = retire.Position,
            Receipts = [receipt],
            History = [freeze.Encode(), retire.Encode()],
        };
        var replay = (image with { Owned = [] }).Restore();
        var clock = new WallSteppedClock(new DateTimeOffset(receipt.CreatedUtc).AddHours(1));
        var table = new GroupIdempotencyState(10, TimeSpan.FromDays(1), clock);
        table.MarkOutcomesRebuilt();
        var restored = later ? receipt with { LogIndex = 5, Term = 3 } : receipt;
        table.RecordCommittedOutcome(in restored);
        _ = await Assert.That(table.ExportResolved(out _).Count).IsEqualTo(1);
        var next = RangePayloadEffects.Retire(image, retire, replay, table);
        _ = await Assert.That(next.Receipts.Length).IsEqualTo(0);
        _ = await Assert.That(table.ExportResolved(out _, 4).Count).IsEqualTo(0);
        _ = await Assert.That(table.ExportResolved(out _).Count).IsEqualTo(later ? 1 : 0);
    }

    /// <summary>AR17. A surviving imported result retains its source position and activation after reindexing.</summary>
    [Test]
    public async Task CollectionPreservesLaterImportedReceipt()
    {
        var seal = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(2, 2),
            RangeTransferStep.Seal,
            new HandoffLogPosition(90, 8),
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(2, 2));
        var activation = seal with { Position = new HandoffLogPosition(3, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(80, 4) };
        var publish = activation with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(81, 4) };
        var mutation = Removal(2);
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true) with { LogIndex = 87, Term = 8 };
        var later = receipt with
        {
            OperationId = Guid.CreateVersion7(new DateTimeOffset(receipt.CreatedUtc).AddSeconds(1)).ToString("N"),
            LogIndex = 88,
            ResolvedUtc = receipt.CreatedUtc.AddSeconds(1),
        };
        var image = Image(Target) with
        {
            Applied = publish.Position,
            History = [seal.Encode(), activation.Encode(), publish.Encode()],
            Owned = [Parent with { Id = Guid.NewGuid(), Owner = Target.GroupId, Epoch = Parent.Epoch + 1 }],
            Floors = [new RangeRejectionFloor(0, Parent.End, -1)],
            Receipts = [receipt, later],
            Imports =
            [
                new RangeReceiptImport(0, Identity.Attempt, Source.GroupId, activation.Position),
                new RangeReceiptImport(1, Identity.Attempt, Source.GroupId, activation.Position),
            ],
        };
        var item = new RangeRetryRecord(ClusterId, Target.GroupId, 1, new HandoffLogPosition(5, 2), receipt.ResolvedUtc!.Value.Ticks);
        var next = RangeGroupImage.Unpack(RangeRetryCollection.Apply(image, image.Restore(), item, null).Pack());
        _ = await Assert.That(next.Imports.Length).IsEqualTo(1);
        _ = await Assert.That(next.Imports[0]).IsEqualTo(image.Imports[1] with { Receipt = 0 });
        _ = await Assert.That(next.Receipts.Length).IsEqualTo(1);
        _ = await Assert.That(next.Receipts[0].LogIndex).IsEqualTo(88UL);
        _ = await Assert.That(next.Receipts[0].OperationId).IsEqualTo(later.OperationId);
    }

    /// <summary>Checks that published receipts free the next import without changing neighbor floors.</summary>
    /// <param name="sourceCollectedLater">Whether the source collects receipts after transfer.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PublishedReceiptsPreserveNeighborFloors(bool sourceCollectedLater)
    {
        var partial = Identity with { Through = HandoffBoundary.FromKey("cache", "gone"u8) };
        var seal = new RangeTransferRecord(
            partial,
            new HandoffLogPosition(2, 2),
            RangeTransferStep.Seal,
            new HandoffLogPosition(90, 8),
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(2, 2));
        var activation = seal with { Position = new HandoffLogPosition(3, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(80, 4) };
        var publish = activation with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(81, 4) };
        var mutation = Removal(2);
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true) with { LogIndex = 87, Term = 8 };
        var hash = RangePartitioner.Hash("gone");
        var image = Image(Target) with
        {
            Applied = publish.Position,
            History = [seal.Encode(), activation.Encode(), publish.Encode()],
            Floors = [new RangeRejectionFloor(0, (UInt128)hash + 1, -1)],
            Receipts = [receipt],
            Imports = [new RangeReceiptImport(0, partial.Attempt, Source.GroupId, activation.Position)],
        };
        var budget = RangeReceiptBudget.Of(image.Receipts);
        var replay = image.Restore();
        var item = new RangeRetryRecord(ClusterId, Target.GroupId, 1, new HandoffLogPosition(5, 2), receipt.ResolvedUtc!.Value.Ticks, partial.Attempt);
        _ = await Assert.That(budget.FitsImports(image.Imports.Length, default, 1)).IsFalse();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, item.CutoffUtcTicks)).IsFalse();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, item.CutoffUtcTicks - 1, partial.Attempt)).IsFalse();
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, item.CutoffUtcTicks, partial.Attempt)).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((image, replay, item), static input => RangeRetryCollection.Apply(input.image, input.replay, input.item with { PreviousBatch = Guid.NewGuid() }, null));
        var decoded = RangeRetryRecord.Decode(item.Encode());
        var recovered = RangeGroupImage.Unpack(RangeRetryCollection.Apply(image, replay, decoded, null).Pack());
        _ = await Assert.That(budget.FitsImports(recovered.Imports.Length, default, 1)).IsTrue();
        _ = await Assert.That(recovered.Receipts.Length).IsEqualTo(0);
        _ = await Assert.That(RangeRejectionFloor.Allows(recovered.Floors, hash, receipt.OperationId)).IsFalse();
        _ = await Assert.That(RangeRejectionFloor.Allows(recovered.Floors, hash - 1, receipt.OperationId)).IsTrue();

        var tail = partial with { Attempt = Guid.NewGuid(), After = partial.Through, Through = null };
        var ready = seal with { Identity = tail, Position = new HandoffLogPosition(6, 2), Seal = new HandoffLogPosition(6, 2), Freeze = new HandoffLogPosition(95, 8) };
        var apply = ready with { Position = new HandoffLogPosition(7, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(90, 4) };
        var prefix = recovered with { Applied = apply.Position, History = [.. recovered.History, ready.Encode(), apply.Encode()] };
        var issued = recovered.Floors[^1].Issued;
        var incoming = sourceCollectedLater ? issued + 1 : -1;
        var merged = RangePayloadEffects.Import(prefix, apply, new RangeTransferPayloadResult([], [new RangeRejectionFloor(0, Parent.End, incoming)], []));
        _ = await Assert.That(merged.Floors.Length).IsEqualTo(3);
        _ = await Assert.That(merged.Floors[0]).IsEqualTo(new RangeRejectionFloor(0, hash, -1));
        _ = await Assert.That(merged.Floors[1]).IsEqualTo(new RangeRejectionFloor(hash, (UInt128)hash + 1, Math.Max(issued, incoming)));
        _ = await Assert.That(merged.Floors[2]).IsEqualTo(new RangeRejectionFloor(hash + 1, Parent.End, incoming));
    }

    /// <summary>AR17. A frozen prefix and a retired partial batch both retain the shared collision bucket.</summary>
    /// <param name="retired">Whether the source has retired the range.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CollectionCannotChangePartialTransfer(bool retired)
    {
        var mutation = Removal(2);
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        var freeze = Freeze with
        {
            Position = new HandoffLogPosition(3, 2),
            Freeze = new HandoffLogPosition(3, 2),
            Identity = Identity with { Through = HandoffBoundary.FromKey("before", "gone"u8) },
        };
        var retire = freeze with
        {
            Step = RangeTransferStep.Retire,
            Position = new HandoffLogPosition(4, 2),
            Seal = new HandoffLogPosition(3, 2),
            Decision = new HandoffLogPosition(8, 3),
            Publication = new HandoffLogPosition(9, 3),
        };
        var image = Image(Source) with
        {
            Applied = retired ? retire.Position : freeze.Position,
            Receipts = [receipt],
            History = retired ? [freeze.Encode(), retire.Encode()] : [freeze.Encode()],
        };
        var replay = image.Restore();
        var item = new RangeRetryRecord(ClusterId, Source.GroupId, 1, new HandoffLogPosition(image.Applied.Index + 1, 2), receipt.ResolvedUtc!.Value.Ticks);
        _ = await Assert.That(replay.Pins(image.Applied.Index)).IsEqualTo(!retired);
        _ = await Assert.That(RangeRetryCollection.HasEligible(image, replay, item.CutoffUtcTicks)).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((image, replay, item), static input => RangeRetryCollection.Apply(input.image, input.replay, input.item, null));
        if (retired)
        {
            var next = RangeRetryCollection.Apply(image, replay, item with { PreviousBatch = Identity.Attempt }, null);
            var hash = RangePartitioner.Hash("gone");
            _ = await Assert.That(next.Receipts.Length).IsEqualTo(0);
            _ = await Assert.That(RangeRejectionFloor.Allows(next.Floors, hash, receipt.OperationId)).IsFalse();
            _ = await Assert.That(RangeRejectionFloor.Allows(next.Floors, hash - 1, receipt.OperationId)).IsTrue();
            _ = await Assert.That(RangeRejectionFloor.Allows(next.Floors, hash + 1, receipt.OperationId)).IsTrue();
        }
    }

    private static async Task<GroupSnapshot> CaptureFloorAsync(
        string sender,
        RangeGroupImage seed,
        ReplicaLogRecord mutation,
        RangeRetryRecord collect,
        FusedWriteHarness harness,
        CancellationToken token)
    {
        await using var registry = Registry(sender);
        var log = await OpenAsync(registry, Source, token);
        _ = await log.AdvanceCommitAsync(1, token);
        _ = await log.AdvanceAppliedAsync(1, token);
        log.BindRangeCapture(ClusterId, _ => seed.Pack());
        _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        _ = await Assert.That(await TryAppendAsync(registry, new RangeMutationCodec(ClusterId, Parent, 1), mutation, token)).IsTrue();
        var entry = new FollowerLogEntry(3, 2, collect.Encode());
        var request = new FollowerLogAppendRequest("b", 2, 2, 2, 2, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(3, token)).Success).IsTrue();
        _ = await log.AdvanceAppliedAsync(3, token);
        var current = await MutationParticipant(harness).RestoreAsync(log, 3, token);
        log.BindRangeCapture(ClusterId, _ => current!.Image.Pack());
        _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var capture = await log.CaptureSnapshotAsync(token);
        _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
        var snapshot = await DecodeAsync(capture.Snapshot);
        _ = await Assert.That(snapshot.RetryCheckpoint.IsEmpty).IsTrue();
        _ = await Assert.That(snapshot.CommittedOutcomes.Count).IsEqualTo(0);
        return snapshot;
    }

    private static ReplicaStateCommitRequest<byte[]> Retry(string key, string operation, byte[] digest)
    {
        return new ReplicaStateCommitRequest<byte[]>(
            ("cache", operation, key),
            digest,
            static value => value,
            static (_, _, _, _) => throw new InvalidOperationException("Replaying a retry must not prepare a mutation."));
    }
}
