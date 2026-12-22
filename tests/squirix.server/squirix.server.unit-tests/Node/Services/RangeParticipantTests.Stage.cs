using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    [Test]
    public async Task LargeSealedStageSurvivesRestart(CancellationToken token)
    {
        const int Limit = 8 * 1024;
        using var directory = new TempDirectory("range-large-stage");
        var bytes = await ExportValuesAsync(token, 400 * 1024);
        _ = await Assert.That(bytes.Length).IsGreaterThan(Limit);
        var decision = new RangeDecision(Change, 6);
        var digest = ReplicaTargetStageDigest.Empty;
        var count = 0;
        RangeTransferRecord seal;
        await using (var registry = Registry(directory, Limit))
        {
            var log = await OpenAsync(registry, Target, token);
            await SeedAsync(log, Target, token);
            var participant = Staging(() => Catalog(decision));
            _ = await participant.RestoreAsync(log, 1, token);
            for (var offset = 0; offset < bytes.Length; offset += HandoffFields.ImageChunkBytes)
            {
                var part = bytes.AsMemory(offset, Math.Min(HandoffFields.ImageChunkBytes, bytes.Length - offset));
                var chunk = new RangeTransferRecord(Identity, new((ulong)count + 2, 2), RangeTransferStep.Chunk,
                    Cut, count, ReplicaTargetStageDigest.Hash(part.Span), part);
                digest = ReplicaTargetStageDigest.Extend(digest, chunk.Digest);
                await ApplyStageAsync(log, participant, chunk, token);
                count++;
            }

            _ = await Assert.That(count).IsGreaterThanOrEqualTo(4);
            var position = new HandoffLogPosition((ulong)count + 2, 2);
            seal = new RangeTransferRecord(Identity, position, RangeTransferStep.Seal, Cut, count, digest, Seal: position);
            await ApplyStageAsync(log, participant, seal, token);
            log.BindRangeCapture(Cluster, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(position.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            _ = await Assert.That((await log.CaptureSnapshotAsync(token)).Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NotReady);
        }

        await using var recovered = Registry(directory, Limit);
        var durable = await OpenAsync(recovered, Target, token);
        var prefix = (await Staging(() => Catalog(decision)).RestoreAsync(durable, seal.Position.Index, token))!;
        _ = await Assert.That(prefix.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(seal);
        _ = await Assert.That(prefix.ForkReplay().Pins(2)).IsTrue();
        _ = await Assert.That(durable.Idempotency.HasUnresolvedThrough(seal.Position.Index)).IsFalse();
        var activation = seal with { Position = new(seal.Position.Index + 1, 3), Step = RangeTransferStep.Activate, Decision = new(8, 3) };
        await using var stream = await RangeParticipantStage.OpenAsync(durable, activation, token);
        _ = await Assert.That(stream.Length).IsEqualTo((long)bytes.Length);
        var restored = new byte[bytes.Length];
        await stream.ReadExactlyAsync(restored, token);
        _ = await Assert.That(restored.AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    [Test]
    public async Task StageAbortSurvivesCompaction(CancellationToken token)
    {
        using var directory = new TempDirectory("range-stage-abort");
        var bytes = await ExportValuesAsync(token);
        var chunk = new RangeTransferRecord(Identity, new(2, 2), RangeTransferStep.Chunk, Cut, 0, ReplicaTargetStageDigest.Hash(bytes), bytes);
        var abort = new RangeTransferRecord(Identity, new(3, 2), RangeTransferStep.Abort, Cut, 1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest), Decision: new(8, 3));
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
            await RejectAsync(chunk with { Position = new(3, 2), Sequence = 2 });
            await RejectAsync(chunk with { Position = new(3, 2), Sequence = 1, Freeze = new(2, 3) });
            await RejectAsync(new RangeTransferRecord(Identity, new(3, 2), RangeTransferStep.Seal, Cut, 1, ReplicaTargetStageDigest.Empty, Seal: new(3, 2)));
            state = Catalog(new RangeDecision(Change, 6, Decision: 8, Aborted: true, DecisionTerm: 3));
            var closed = await ApplyStageAsync(log, participant, abort, token);
            _ = await Assert.That(closed.Used).IsEqualTo(closed.Retained);
            log.BindRangeCapture(Cluster, participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.Compacted);

            async Task RejectAsync(RangeTransferRecord record)
            {
                _ = await Assert.That(() => prefix.ForkReplay().Append(record.Encode(), record.Position)).Throws<InvalidDataException>();
            }
        }

        await using var recovered = Registry(directory);
        var durable = await OpenAsync(recovered, Target, token);
        var successor = Staging(() => state);
        var restored = (await successor.RestoreAsync(durable, 3, token))!;
        _ = await Assert.That(restored.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(abort);
        _ = await Assert.That(restored.ForkReplay().Pins(3)).IsFalse();
        var late = chunk with { Position = new(4, 2) };
        _ = await Assert.That(() => restored.ForkReplay().Append(late.Encode(), late.Position)).Throws<InvalidDataException>();
        var retry = Change with { Attempt = Guid.NewGuid() };
        var ranges = state.Ranges!;
        state = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [.. ranges.Metadata.Decisions, new(retry, 9)] } } };
        var next = await ApplyStageAsync(durable, successor, late with { Identity = RangeHandoffProof.Identity(Cluster, retry) }, token);
        _ = await Assert.That(next.ForkReplay().Latest(Identity.Attempt)).IsEqualTo(abort);
        _ = await Assert.That(next.ForkReplay().Latest(retry.Attempt)!.Sequence).IsEqualTo(1);
        _ = await Assert.That(next.ForkReplay().Pins(4)).IsTrue();
    }

    [Test]
    public async Task SnapshotWaitsForPublishedCursor()
    {
        var bound = HandoffBoundary.FromKey("cache", "gone"u8);
        var change = Change with { Through = bound };
        var partial = RangeHandoffProof.Identity(Cluster, change);
        var seal = new RangeTransferRecord(partial, new(2, 2), RangeTransferStep.Seal, Cut, 0,
            ReplicaTargetStageDigest.Empty, Seal: new(2, 2));
        var activate = seal with { Step = RangeTransferStep.Activate, Position = new(3, 2), Decision = new(8, 3) };
        var publish = activate with { Step = RangeTransferStep.Publish, Position = new(4, 2), Publication = new(10, 3) };
        var image = Image(Target) with
        {
            Applied = publish.Position, History = [seal.Encode(), activate.Encode(), publish.Encode()],
            Floors = [new(0, (UInt128)RangePartitioner.Hash("gone") + 1, -1)],
        };
        var decision = new RangeDecision(change, 6, Cut, seal.Position, seal.Digest, 8, false, activate.Position,
            10, DecisionTerm: 3, PublicationTerm: 3);
        var state = Catalog(decision with { Published = 0, PublicationTerm = 0 });
        var install = new RangeInstall(image, () => state, null!);
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        var behind = decision with { Change = change with { Through = HandoffBoundary.FromKey("cache", "other"u8) } };
        state = Partial(behind);
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        state = Partial(decision);
        _ = await Assert.That(install.IsCurrent()).IsTrue();
        state = Catalog(decision with { Change = Change });
        _ = await Assert.That(install.IsCurrent()).IsFalse();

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
        new(Cluster, Target.GroupId, catalog, null!, static (_, _) => throw new InvalidOperationException("Unexpected activation."));

    private static async Task<RangeServingPrefix> ApplyStageAsync(IFollowerLog log, RangeParticipant participant,
        RangeTransferRecord record, CancellationToken token)
    {
        await AppendAsync(log, record, token);
        var next = await participant.ApplyAsync(record, token);
        _ = await Assert.That((await log.AdvanceAppliedAsync(record.Position.Index, token)).Success).IsTrue();
        return next;
    }
}
