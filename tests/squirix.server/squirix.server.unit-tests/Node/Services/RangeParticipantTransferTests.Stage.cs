using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeReplaySetup;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies source fences, target staging, and voting during range transfers.</summary>
public sealed partial class RangeParticipantTransferTests
{
    /// <summary>Checks that large sealed stage survives restart.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LargeSealedStageSurvivesRestart(CancellationToken token)
    {
        const int limit = 8 * 1024;
        using var directory = new TempDirectory("range-large-stage");
        var bytes = await ExportValuesAsync(token, 400 * 1024);
        _ = await Assert.That(bytes.Length).IsGreaterThan(limit);
        var decision = new RangeDecision(Change, 6);
        var digest = ReplicaTargetStageDigest.Empty;
        var count = 0;
        RangeTransferRecord seal;
        await using (var registry = Registry(directory, limit))
        {
            var log = await OpenAsync(registry, Target, token);
            await SeedAsync(log, Target, token);
            var participant = Staging(() => Catalog(decision));
            _ = await participant.RestoreAsync(log, 1, token);
            for (var offset = 0; offset < bytes.Length; offset += HandoffFields.ImageChunkBytes)
            {
                var part = bytes.AsMemory(offset, Math.Min(HandoffFields.ImageChunkBytes, bytes.Length - offset));
                var chunk = new RangeTransferRecord(
                    Identity,
                    new HandoffLogPosition(Convert.ToUInt64(count) + 2, 2),
                    RangeTransferStep.Chunk,
                    Cut,
                    count,
                    ReplicaTargetStageDigest.Hash(part.Span),
                    part);
                digest = ReplicaTargetStageDigest.Extend(digest, chunk.Digest);
                _ = await ApplyStageAsync(log, participant, chunk, token);
                count++;
            }

            _ = await Assert.That(count).IsGreaterThanOrEqualTo(4);
            var position = new HandoffLogPosition(Convert.ToUInt64(count) + 2, 2);
            seal = new RangeTransferRecord(Identity, position, RangeTransferStep.Seal, Cut, count, digest, Seal: position);
            _ = await ApplyStageAsync(log, participant, seal, token);
            log.BindRangeCapture(ClusterId, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(position.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            _ = await Assert.That((await log.CaptureSnapshotAsync(token)).Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NotReady);
        }

        await using var recovered = Registry(directory, limit);
        var durable = await OpenAsync(recovered, Target, token);
        var prefix = (await Staging(() => Catalog(decision)).RestoreAsync(durable, seal.Position.Index, token))!;
        _ = await Assert.That(prefix.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(seal);
        _ = await Assert.That(prefix.ForkReplay().Pins(2)).IsTrue();
        _ = await Assert.That(durable.Idempotency.HasUnresolvedThrough(seal.Position.Index)).IsFalse();
        var activation = seal with { Position = new HandoffLogPosition(seal.Position.Index + 1, 3), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(8, 3) };
        await using var stream = await RangeParticipantStage.OpenAsync(durable, activation, token);
        _ = await Assert.That(stream.Length).IsEqualTo(bytes.LongLength);
        var restored = new byte[bytes.Length];
        await stream.ReadExactlyAsync(restored, token);
        _ = await Assert.That(restored.AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>Checks that stage abort survives compaction.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task StageAbortSurvivesCompaction(CancellationToken token)
    {
        using var directory = new TempDirectory("range-stage-abort");
        var bytes = await ExportValuesAsync(token);
        var chunk = new RangeTransferRecord(Identity, new HandoffLogPosition(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var abort = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(3, 2),
            RangeTransferStep.Abort,
            Cut,
            1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest),
            Decision: new HandoffLogPosition(8, 3));
        var state = Catalog(new RangeDecision(Change, 6));
        await using (var registry = Registry(directory))
        {
            var log = await OpenAsync(registry, Target, token);
            await SeedAsync(log, Target, token);
            var participant = Staging(() => state);
            _ = await participant.RestoreAsync(log, 1, token);
            var prefix = await ApplyStageAsync(log, participant, chunk, token);
            var pending = prefix.ForkReplay().Latest(Identity.Attempt)!;
            _ = await Assert.That((pending.Step, pending.Sequence)).IsEqualTo((RangeTransferStep.Chunk, 1));
            _ = await Assert.That(pending.Seal).IsNull();
            await RejectAsync(chunk with { Position = new HandoffLogPosition(3, 2), Sequence = 2 });
            await RejectAsync(chunk with { Position = new HandoffLogPosition(3, 2), Sequence = 1, Freeze = new HandoffLogPosition(2, 3) });
            await RejectAsync(new RangeTransferRecord(Identity, new HandoffLogPosition(3, 2), RangeTransferStep.Seal, Cut, 1, ReplicaTargetStageDigest.Empty, Seal: new HandoffLogPosition(3, 2)));
            state = Catalog(new RangeDecision(Change, 6, Decision: 8, Aborted: true, DecisionTerm: 3));
            var closed = await ApplyStageAsync(log, participant, abort, token);
            _ = await Assert.That(closed.Used).IsEqualTo(closed.Retained);
            log.BindRangeCapture(ClusterId, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);

            async Task RejectAsync(RangeTransferRecord record)
            {
                _ = NodeExceptionAssert.For<InvalidDataException>().Throws((prefix, record), static input => input.prefix.ForkReplay().Append(input.record.Encode(), input.record.Position));
            }
        }

        await using var recovered = Registry(directory);
        var durable = await OpenAsync(recovered, Target, token);
        var successor = Staging(() => state);
        var restored = (await successor.RestoreAsync(durable, 3, token))!;
        _ = await Assert.That(restored.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(abort);
        _ = await Assert.That(restored.ForkReplay().Pins(3)).IsFalse();
        var late = chunk with { Position = new HandoffLogPosition(4, 2) };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((restored, late), static input => input.restored.ForkReplay().Append(input.late.Encode(), input.late.Position));
        var retry = Change with { Attempt = Guid.NewGuid() };
        var ranges = state.Ranges!;
        state = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [.. ranges.Metadata.Decisions, new RangeDecision(retry, 9)] } } };
        var next = await ApplyStageAsync(durable, successor, late with { Identity = RangeHandoffProof.Identity(ClusterId, retry) }, token);
        _ = await Assert.That(next.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(abort);
        _ = await Assert.That(next.ForkReplay().Latest(retry.Attempt)?.Sequence).IsEqualTo(1);
        _ = await Assert.That(next.ForkReplay().Pins(4)).IsTrue();
    }

    /// <summary>Checks that snapshot waits for published cursor.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SnapshotWaitsForPublishedCursor()
    {
        var bound = HandoffBoundary.FromKey("cache", "gone"u8);
        var change = Change with { Through = bound };
        var partial = RangeHandoffProof.Identity(ClusterId, change);
        var seal = new RangeTransferRecord(
            partial,
            new HandoffLogPosition(2, 2),
            RangeTransferStep.Seal,
            Cut,
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(2, 2));
        var activate = seal with { Step = RangeTransferStep.Activate, Position = new HandoffLogPosition(3, 2), Decision = new HandoffLogPosition(8, 3) };
        var publish = activate with { Step = RangeTransferStep.Publish, Position = new HandoffLogPosition(4, 2), Publication = new HandoffLogPosition(10, 3) };
        var image = Image(Target) with
        {
            Applied = publish.Position,
            History = [seal.Encode(), activate.Encode(), publish.Encode()],
            Floors = [new RangeRejectionFloor(0, (UInt128)RangePartitioner.Hash("gone") + 1, -1)],
        };
        var decision = new RangeDecision(
            change,
            6,
            Cut,
            seal.Position,
            seal.Digest,
            8,
            false,
            activate.Position,
            10,
            DecisionTerm: 3,
            PublicationTerm: 3);
        var state = Catalog(decision with { Published = 0, PublicationTerm = 0 });
        var install = new RangeInstall(image, () => state, UnusedPayload());
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        var behind = decision with { Change = change with { Through = HandoffBoundary.FromKey("cache", "other"u8) } };
        state = Partial(behind);
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        state = Partial(decision);
        _ = await Assert.That(install.IsCurrent()).IsTrue();
        state = Catalog(decision with { Change = Change });
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        return;

        static CatalogCheckpoint Partial(RangeDecision item)
        {
            var catalog = Catalog(item);
            var ranges = catalog.Ranges!;
            return catalog with
            {
                Ranges = ranges with { Routes = [Parent], Metadata = ranges.Metadata with { Overlays = [RangeBatchLedger.Overlay(item)] } },
            };
        }
    }

    private static RangeParticipant Staging(Func<CatalogCheckpoint> catalog) =>
        new(ClusterId, Target.GroupId, catalog, UnusedPayload(), static (_, _) => throw new InvalidOperationException("Unexpected activation."));

    private static async Task<RangeServingPrefix> ApplyStageAsync(
        IFollowerLog log,
        RangeParticipant participant,
        RangeTransferRecord record,
        CancellationToken token)
    {
        await AppendAsync(log, record, token);
        var next = await participant.ApplyAsync(record, token);
        _ = await Assert.That((await log.AdvanceAppliedAsync(record.Position.Index, token)).Success).IsTrue();
        return next;
    }
}
