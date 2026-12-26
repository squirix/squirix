using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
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
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Restart the real participant over retained group journals and published range snapshots.</summary>
public sealed partial class RangeParticipantTests
{
    /// <summary>A frozen source resumes only after an exact committed abort. A durable release survives compaction.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task AbortedSourceRestoresOnlyExactGeneration(CancellationToken token)
    {
        using var root = new TempDirectory("range-participant-source");
        using var data = new TempDirectory("range-participant-source-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var cache = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(cache.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var decision = new RangeDecision(Change, 6);
        var release = Freeze with { Step = RangeTransferStep.ReleaseFence, Position = new HandoffLogPosition(3, 2), Decision = new HandoffLogPosition(8, 3) };
        await TransferChecks.FreezeSourceAsync(root, Create, release, token);

        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            var participant = Create();
            var restored = await participant.RestoreAsync(log, 2, token);
            _ = await Assert.That(restored!.Covers(ClusterId, 2, 1, 2, "cache", "key")).IsFalse();
            decision = decision with { Aborted = true, Decision = 8, DecisionTerm = 3 };
            _ = await Assert.That(participant.Authorizes(release)).IsTrue();
            _ = await Assert.That(participant.Authorizes(release with { Decision = new HandoffLogPosition(8, 4) })).IsFalse();
            _ = await Assert.That(participant.ApplyAsync(release with { Position = new HandoffLogPosition(4, 2) }, token).AsTask()).Throws<InvalidDataException>();
            await AppendAsync(log, release, token);
            var resumed = await participant.ApplyAsync(release, token);
            _ = await Assert.That(resumed.Covers(ClusterId, 3, 1, 2, "cache", "key")).IsTrue();
            _ = await Assert.That(participant.Capture(2).IsEmpty).IsTrue();
            _ = await log.AdvanceAppliedAsync(3, token);
            log.BindRangeCapture(ClusterId, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var reopened = Registry(root);
        var final = await OpenAsync(reopened, Source, token);
        _ = await Assert.That(Create().RestoreAsync(final, 2, token).AsTask()).Throws<InvalidDataException>();
        var recovered = await Create().RestoreAsync(final, 3, token);
        _ = await Assert.That(recovered!.Covers(ClusterId, 3, 1, 2, "cache", "key")).IsTrue();
        _ = await Assert.That(recovered.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(release);

        await TransferChecks.VerifyRetryFenceAsync(recovered, release);
        return;

        RangeParticipant Create()
        {
            return new RangeParticipant(
            ClusterId,
            Source.GroupId,
            () => Catalog(decision),
            payload,
            static (_, _) => throw new InvalidOperationException("The source cannot activate a target."));
        }
    }

    /// <summary>A late initial map is consulted before admitting and applying the first freeze after an election.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task InitialMapAfterVotingPrecedesFirstFreeze(CancellationToken token)
    {
        using var root = new TempDirectory("range-late-placement");
        using var data = new TempDirectory("range-late-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var cache = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(cache.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Source, token);
        _ = await log.AdvanceCommitAsync(1, token);
        CatalogCheckpoint? catalog = null;
        var participant = new RangeParticipant(ClusterId, Source.GroupId, () => catalog, payload, static (_, _) => Task.CompletedTask);
        var initial = await participant.RestoreAsync(log, 1, token);
        _ = await Assert.That(initial!.Image.Owned.Length).IsEqualTo(0);
        _ = await Assert.That(participant.Authorizes(Freeze)).IsFalse();
        catalog = Catalog(new RangeDecision(Change, 6));
        var stale = catalog with { Ranges = catalog.Ranges! with { Routes = [Parent with { Epoch = 2 }] } };
        var expected = catalog;
        catalog = stale;
        _ = await Assert.That(participant.Authorizes(Freeze)).IsFalse();
        catalog = expected;
        _ = await Assert.That(participant.Authorizes(Freeze)).IsTrue();
        await AppendAsync(log, Freeze, token);
        var frozen = await participant.ApplyAsync(Freeze, token);
        _ = await Assert.That(frozen.Image.Owned[0]).IsEqualTo(Parent);
        _ = await Assert.That(frozen.ForkReplay().Pins(2)).IsTrue();
    }

    /// <summary>Committed target chunks restore receipt evidence without rewriting the already durable cache.</summary>
    /// <param name="compact">Whether to compact the published terminal before restarting.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TargetRetainsWalThroughPublication(bool compact, CancellationToken token)
    {
        using var root = new TempDirectory("range-participant-target");
        using var data = new TempDirectory("range-participant-target-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var cache = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(cache.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var (receipt, chunk, seal) = await TransferChecks.ExportReceiptAsync(payload, token);
        var activate = seal with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(8, 3) };
        var publish = activate with { Position = new HandoffLogPosition(5, 2), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(10, 3) };
        var decision = new RangeDecision(Change, 6);
        var barriers = 0;
        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Target, token);
            await SeedAsync(log, Target, token);
            var participant = Create();
            _ = await participant.RestoreAsync(log, 1, token);
            await TransferChecks.ApplyTargetAsync(log, participant, Create, receipt, (chunk, seal, activate, publish), Advance, token);

            var terminal = RangeGroupImage.Unpack(participant.Capture(5).Span);
            await VerifyPublishedInstallAsync(terminal, decision, payload);
            await TransferChecks.CheckTerminalAsync(terminal, compact, log, participant, token);
        }

        await using var reopened = Registry(root);
        var durable = await OpenAsync(reopened, Target, token);
        var recovered = await Create().RestoreAsync(durable, 5, token);
        await TransferChecks.VerifyTargetRetryAsync(recovered!, receipt, seal, activate, publish, barriers);
        decision = decision with { Applied = new HandoffLogPosition(4, 1) };
        _ = await Assert.That(Create().RestoreAsync(durable, 5, token).AsTask()).Throws<InvalidDataException>();
        return;

        void Advance(RangeTransferStep step)
        {
            if (step == RangeTransferStep.Activate)
                decision = decision with { Barrier = Cut, Ready = seal.Position, Digest = seal.Digest, Decision = 8, DecisionTerm = 3 };
            if (step == RangeTransferStep.Publish)
                decision = decision with { Applied = activate.Position, Published = 10, PublicationTerm = 3 };
        }

        RangeParticipant Create()
        {
            return new RangeParticipant(ClusterId, Target.GroupId, () => Catalog(decision), payload, (_, _) =>
            {
                barriers++;
                return Task.CompletedTask;
            });
        }
    }

    /// <summary>An exact empty freeze transfers no chunks but still requires a durable seal and publication.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task EmptyIntervalRequiresPublishedSeal(CancellationToken token)
    {
        using var root = new TempDirectory("range-empty");
        using var data = new TempDirectory("range-empty-cache");
        await using var journal = await StallableJournal.CreateAsync(data, false, token);
        var harness = new FusedWriteHarness(data, journal);
        var cache = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(cache.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var image = Image(Source) with { Applied = Cut, History = [Freeze.Encode()], Floors = [new RangeRejectionFloor(0, Parent.End, -1)] };
        var status = new FollowerLogStatus(
            Source.StorageId,
            default,
            1,
            2,
            "b",
            2,
            2,
            2,
            2,
            FollowerLogReadiness.Ready,
            GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
        };
        var pin = new RangeBatchPin(image, status, Cut, true, false);
        await using var export = new MemoryStream();
        _ = await Assert.That(await payload.ExportAsync(Freeze, () => pin, export, token)).IsEqualTo(0L);
        var manifest = await RangeTransferChunks.SendAsync(
            Freeze,
            export,
            export.Length,
            static (_, _, _, _) => throw new InvalidOperationException("Unexpected payload chunk."),
            token);
        var seal = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(2, 2),
            RangeTransferStep.Seal,
            Cut,
            manifest.Count,
            manifest.Digest,
            Seal: new HandoffLogPosition(2, 2));
        var activate = seal with { Position = new HandoffLogPosition(3, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(8, 3) };
        var publish = activate with { Position = new HandoffLogPosition(4, 2), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(10, 3) };
        var decision = new RangeDecision(Change, 6, Cut, seal.Position, seal.Digest, 8, DecisionTerm: 3);
        await using var registry = Registry(root);
        var log = await OpenAsync(registry, Target, token);
        await SeedAsync(log, Target, token);
        var target = new RangeParticipant(ClusterId, Target.GroupId, () => Catalog(decision), payload, static (_, _) => Task.CompletedTask);
        _ = await target.RestoreAsync(log, 1, token);
        foreach (var record in new[] { seal, activate, publish })
        {
            if (record == publish)
                decision = decision with { Published = 10, PublicationTerm = 3, Applied = activate.Position };
            await AppendAsync(log, record, token);
            var view = await target.ApplyAsync(record, token);
            _ = await Assert.That(view.Covers(ClusterId, record.Position.Index, 1, 2, "cache", "empty")).IsEqualTo(record == publish);
            _ = await log.AdvanceAppliedAsync(record.Position.Index, token);
        }

        _ = await Assert.That(RangeGroupImage.Unpack(target.Capture(4).Span).Floors[0].Issued).IsEqualTo(-1L);
    }

    private static async Task VerifyPublishedInstallAsync(RangeGroupImage terminal, RangeDecision decision, RangeTransferPayload payload)
    {
        _ = await Assert.That(terminal.SummarizedAttempts[0]).IsEqualTo(Identity.Attempt);
        _ = await Assert.That(terminal.History.Length).IsEqualTo(3);
        var install = new RangeInstall(terminal, () => Catalog(decision), payload);
        _ = await Assert.That(install.IsCurrent()).IsTrue();
        decision = decision with { Published = 0, PublicationTerm = 0 };
        _ = await Assert.That(install.IsCurrent()).IsFalse();
    }

    private static class TransferChecks
    {
        internal static async Task VerifyRetryFenceAsync(RangeServingPrefix recovered, RangeTransferRecord release)
        {
            var delayed = Freeze with { Position = new HandoffLogPosition(4, 3), Freeze = new HandoffLogPosition(4, 3) };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((recovered, delayed), static input => input.recovered.ForkReplay().Append(input.delayed.Encode(), input.delayed.Position));
            var retry = delayed with { Identity = Identity with { Attempt = Guid.NewGuid() } };
            var replay = recovered.ForkReplay();
            replay.Append(retry.Encode(), retry.Position);
            var lateAbort = release with { Position = new HandoffLogPosition(5, 3) };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((replay, lateAbort), static input => input.replay.Append(input.lateAbort.Encode(), input.lateAbort.Position));
            _ = await Assert.That(replay.Latest(retry.Identity.Attempt)).IsEqualTo(retry);
            _ = await Assert.That(replay.Pins(4)).IsTrue();
        }

        internal static async Task CheckTerminalAsync(RangeGroupImage terminal, bool compact, IFollowerLog log, RangeParticipant participant, CancellationToken token)
        {
            var unfinished = terminal with { History = terminal.History[..2] };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(unfinished, static input => input.Pack());
            var removed = terminal with { SummarizedAttempts = [] };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(removed, static input => input.Pack());
            if (compact)
            {
                log.BindRangeCapture(ClusterId, participant.Capture);
                _ = await Assert.That(await log.CompactThroughAsync(5, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        internal static async Task FreezeSourceAsync(string root, Func<RangeParticipant> create, RangeTransferRecord release, CancellationToken token)
        {
            await using var registry = Registry(root);
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            var participant = create();
            var initial = await participant.RestoreAsync(log, 1, token);
            _ = await Assert.That(initial!.Covers(ClusterId, 1, 1, 1, "cache", "key")).IsTrue();
            _ = await Assert.That(participant.Authorizes(Freeze)).IsTrue();
            _ = await Assert.That(participant.Authorizes(release)).IsFalse();
            await AppendAsync(log, Freeze, token);
            var pinned = await participant.ApplyAsync(Freeze, token);
            _ = await Assert.That(participant.Authorizes(Freeze)).IsFalse();
            _ = await Assert.That(pinned.Covers(ClusterId, 2, 1, 2, "cache", "key")).IsFalse();
            _ = await Assert.That(participant.Capture(2).IsEmpty).IsTrue();
            _ = await log.AdvanceAppliedAsync(2, token);
            await using var stream = await participant.ExportAsync(Freeze, token);
            _ = await Assert.That(stream.Length > 0).IsTrue();
            _ = await Assert.That(stream.Position).IsEqualTo(0L);
            var candidate = new RangePrecopy(Identity, new HandoffLogPosition(1, 1));
            var key = new CacheKey("cache", "key");
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText("first"), 1)
            {
                ReplicaOrigin = new ReplicaEntryOrigin(Identity.Parent.Owner, 1),
            };
            _ = await Assert.That(candidate.TryAdd(key, entry)).IsTrue();
            _ = await Assert.That(await candidate.VerifyAsync(log, Freeze, 1, token)).IsNull();
            var verified = await candidate.VerifyAsync(log, Freeze, 2, token);
            _ = await Assert.That(verified).IsNotNull();
            _ = await Assert.That(verified!.Find(key, entry)).IsNotNull();
            _ = await Assert.That(verified.Find(key, entry.WithReplicaOrigin(new ReplicaEntryOrigin(Identity.Parent.Owner, 2)))).IsNull();
        }

        internal static async Task<(GroupIdempotencyRecord Receipt, RangeTransferRecord Chunk, RangeTransferRecord Seal)> ExportReceiptAsync(
            RangeTransferPayload payload,
            CancellationToken token)
        {
            var receipt = new GroupIdempotencyRecord(
                "cache",
                "00000000000a70008000000000000000",
                System.Text.Encoding.UTF8.GetBytes("identity"),
                System.Text.Encoding.UTF8.GetBytes("gone"),
                GroupRecordKind.UserMutation,
                DateTime.UnixEpoch,
                DateTime.UnixEpoch,
                1,
                1)
            { RoutingKey = System.Text.Encoding.UTF8.GetBytes("gone") };
            var image = Image(Source) with { Applied = Cut, History = [Freeze.Encode()], Receipts = [receipt] };
            var status = new FollowerLogStatus(
                Source.StorageId,
                default,
                1,
                2,
                "b",
                2,
                2,
                2,
                2,
                FollowerLogReadiness.Ready,
                GroupMemberState.Complete)
            {
                VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
            };
            var pin = new RangeBatchPin(image, status, Cut, true, false);
            await using var export = new MemoryStream();
            var length = await payload.ExportAsync(Freeze, () => pin, export, token);
            _ = await Assert.That(length <= HandoffFields.ImageChunkBytes).IsTrue();
            var bytes = export.ToArray();
            var chunk = new RangeTransferRecord(Identity, new HandoffLogPosition(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
            var seal = new RangeTransferRecord(
                Identity,
                new HandoffLogPosition(3, 2),
                RangeTransferStep.Seal,
                Cut,
                1,
                ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
                Seal: new HandoffLogPosition(3, 2));
            return (receipt, chunk, seal);
        }

        internal static async Task ApplyTargetAsync(
            IFollowerLog log,
            RangeParticipant participant,
            Func<RangeParticipant> create,
            GroupIdempotencyRecord receipt,
            (RangeTransferRecord Chunk, RangeTransferRecord Seal, RangeTransferRecord Activate, RangeTransferRecord Publish) records,
            Action<RangeTransferStep> advance,
            CancellationToken token)
        {
            var (chunk, seal, activate, publish) = records;
            foreach (var record in new[] { chunk, seal, activate, publish })
            {
                advance(record.Step);

                _ = await Assert.That(participant.Authorizes(record)).IsTrue();
                await AppendAsync(log, record, token);
                var state = await participant.ApplyAsync(record, token);
                _ = await Assert.That(state.Covers(ClusterId, record.Position.Index, 1, 2, "cache", "gone")).IsEqualTo(record == publish);
                _ = await log.AdvanceAppliedAsync(record.Position.Index, token);
                var reserved = RangeReceiptBudget.Of([receipt]);
                _ = await Assert.That(state.Used).IsEqualTo(reserved);
                _ = await Assert.That(state.Retained.Count).IsEqualTo(record == chunk || record == seal ? 0 : 1);
                if (record == seal)
                {
                    var invalid = activate with { Digest = ReplicaTargetStageDigest.Empty };
                    _ = NodeExceptionAssert.For<InvalidDataException>().Throws((state, invalid), static input => input.state.ForkReplay().Append(input.invalid.Encode(), input.invalid.Position));
                    _ = await Assert.That(state.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(seal);
                    var replayed = await create().RestoreAsync(log, seal.Position.Index, token);
                    _ = await Assert.That(replayed!.Used).IsEqualTo(reserved);
                    _ = await Assert.That(replayed.Retained.Count).IsEqualTo(0);
                }

                if (record != publish)
                {
                    _ = await Assert.That(participant.Capture(record.Position.Index).IsEmpty).IsTrue();
                    _ = await Assert.That(participant.CaptureForTransfer(record.Position.Index).IsEmpty).IsTrue();
                }
            }
        }

        internal static async Task VerifyTargetRetryAsync(
            RangeServingPrefix recovered,
            GroupIdempotencyRecord receipt,
            RangeTransferRecord seal,
            RangeTransferRecord activate,
            RangeTransferRecord publish,
            int barriers)
        {
            _ = await Assert.That(recovered.Image.Imports[0].Activation).IsEqualTo(activate.Position);
            _ = await Assert.That(recovered.Image.Receipts[0].OperationId).IsEqualTo(receipt.OperationId);
            _ = await Assert.That(recovered.Covers(ClusterId, 5, 1, 2, "cache", "gone")).IsTrue();
            _ = await Assert.That(barriers).IsEqualTo(1);
            var latest = recovered.ForkReplay().Latest(Identity.Attempt);
            _ = await Assert.That(latest).IsEqualTo(publish);
            var duplicate = activate with { Position = new HandoffLogPosition(6, 3) };
            var abort = seal with { Step = RangeTransferStep.Abort, Position = new HandoffLogPosition(6, 3), Decision = new HandoffLogPosition(11, 3) };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((recovered, duplicate), static input => input.recovered.ForkReplay().Append(input.duplicate.Encode(), input.duplicate.Position));
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((recovered, abort), static input => input.recovered.ForkReplay().Append(input.abort.Encode(), input.abort.Position));
            var now = DateTimeOffset.UnixEpoch.AddDays(1);
            var retry = new ReplicaStateCommitRequest<byte[]>(
                ("cache", receipt.OperationId, "gone"),
                System.Text.Encoding.UTF8.GetBytes("identity"),
                static value => value,
                static (_, _, _, _) => throw new InvalidOperationException("Retry executed twice."));
            _ = await Assert.That(retry.LookupRange(recovered.Image, now, out var original)).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(original.ResolvedUtc).IsEqualTo(receipt.ResolvedUtc);
            _ = await Assert.That(original.OutcomePayload.Span.SequenceEqual(receipt.OutcomePayload.Span)).IsTrue();
            _ = await Assert.That(original.RoutingKey.Span.SequenceEqual(receipt.RoutingKey.Span)).IsTrue();
            var collect = new RangeRetryRecord(ClusterId, Target.GroupId, 1, new HandoffLogPosition(6, 3), now.UtcTicks);
            var collected = RangeRetryCollection.Apply(recovered.Image, recovered.ForkReplay(), collect, null);
            _ = await Assert.That(collected.Imports.Length).IsEqualTo(0);
            _ = await Assert.That(retry.LookupRange(collected, now, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        }
    }
}
