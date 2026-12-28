using System;
using System.Buffers.Binary;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangeMutationSetup;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantMutationTests
{
    /// <summary>A compacted range snapshot can reseed an independent WAL, including the operation outcome, before and after restart.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CompactedRangeTransferRestoresReceipt(CancellationToken token)
    {
        using var root = new TempDirectory("range-installed");
        var mutation = Removal(2) with { DecidedUtcTicks = TimeProvider.System.GetUtcNow().UtcTicks };
        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in mutation, true);
        var image = Image(Source) with { Applied = Cut, Receipts = [receipt] };
        var snapshot = await CompactAsync(mutation, image, token);

        await using (var registry = Registry(root))
        {
            var log = await OpenAsync(registry, Source, token);
            await SeedAsync(log, Source, token);
            var leader = new StateInstallLeader(3, "b", true) { EffectiveVoting = snapshot.VotingConfiguration };
            var foreign = snapshot with { RangeImage = (image with { Cluster = Guid.NewGuid() }).Pack() };
            GroupSnapshot[] invalid =
            [
                foreign, snapshot with { RangeImage = default }, snapshot with { LastIncludedTerm = 1 },
                snapshot with { CommitIndex = 3 }, snapshot with { CommittedOutcomes = [receipt] },
                snapshot with { RangeImage = (image with { Configuration = 2 }).Pack() },
                snapshot with { RangeImage = (image with { History = [Freeze.Encode()], Receipts = [] }).Pack() },
            ];
            foreach (var item in invalid)
            {
                _ = await Assert.That(await BeginAsync(item)).IsNotNull();
                _ = await Assert.That(log.IsComplete).IsTrue();
            }

            _ = await Assert.That(await BeginAsync(snapshot)).IsNull();
            _ = await Assert.That(log.IsComplete).IsFalse();
            _ = await Assert.That((await log.CompleteStateInstallAsync(foreign, leader, token)).Success).IsFalse();
            _ = await Assert.That(log.IsComplete).IsFalse();
            _ = await Assert.That((await log.CompleteStateInstallAsync(snapshot, leader, token)).Success).IsTrue();
            await CheckAsync(log);

            Task<string?> BeginAsync(GroupSnapshot item)
            {
                return log.BeginStateInstallAsync(leader, item.LastIncludedIndex, item.TopologyFingerprint, item.ConfigurationGeneration, item, token);
            }
        }

        await using var reopened = Registry(root);
        await CheckAsync(await OpenAsync(reopened, Source, token));
        return;

        async Task CheckAsync(IFollowerLog log)
        {
            var restored = await log.ReadRangeImageAsync(token);
            _ = await Assert.That(log.IsComplete).IsTrue();
            _ = await Assert.That(restored!.Applied).IsEqualTo(Cut);
            _ = await Assert.That(restored.Receipts.Length).IsEqualTo(1);
            _ = await Assert.That(restored.Receipts[0].OperationId).IsEqualTo(receipt.OperationId);
            var lookup = log.Idempotency.Lookup(receipt.OperationScope, receipt.OperationId, receipt.OperationFingerprint.Span, out var actual);
            _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(actual.OutcomePayload.Span.SequenceEqual(receipt.OutcomePayload.Span)).IsTrue();
            _ = await Assert.That(actual.RoutingKey.Span.SequenceEqual(receipt.RoutingKey.Span)).IsTrue();
        }
    }

    private static async Task<GroupSnapshot> CompactAsync(ReplicaLogRecord mutation, RangeGroupImage image, CancellationToken token)
    {
        using var sender = new TempDirectory("range-compacted");
        await using var registry = Registry(sender);
        var log = await OpenAsync(registry, Source, token);
        await SeedAsync(log, Source, token);
        _ = await Assert.That(await TryAppendAsync(registry, new RangeMutationCodec(ClusterId, Parent, 1), mutation, token)).IsTrue();
        _ = await log.AdvanceCommitAsync(2, token);
        _ = await log.AdvanceAppliedAsync(2, token);
        log.BindRangeCapture(ClusterId, _ => (image with { History = [Freeze.Encode()], Receipts = [] }).Pack());
        _ = await Assert.That((await log.CaptureSnapshotAsync(token)).Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NotReady);
        log.BindRangeCapture(ClusterId, _ => image.Pack());
        _ = await Assert.That(await log.CompactThroughAsync(2, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var capture = await log.CaptureSnapshotAsync(token);
        _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
        _ = await Assert.That(capture.Snapshot.CommittedOutcomes.Count).IsEqualTo(0);
        return await DecodeAsync(capture.Snapshot);
    }

    private static async Task<GroupSnapshot> DecodeAsync(GroupSnapshot snapshot)
    {
        const int limit = GroupSnapshotStore.DefaultMaxSnapshotBytes;
        var buffer = new byte[GroupSnapshotStore.ComputePublishedLength(in snapshot, limit)];
        GroupSnapshotStore.EncodePublished(buffer, in snapshot);
        var header = new ReplicaTransferHeader(Source.StorageId, Guid.NewGuid().ToString("N"), "b", 3);
        var baseline = new ReplicaTransferBaseline(
            snapshot.LastIncludedIndex,
            snapshot.LastIncludedTerm,
            buffer.Length,
            BinaryPrimitives.ReadUInt32LittleEndian(buffer.AsSpan(buffer.Length - sizeof(uint))),
            snapshot.TopologyFingerprint,
            snapshot.ConfigurationGeneration);
        var foreign = new ReplicaTransferTicket(header with { LeaderNodeId = "retired" }, in baseline, 0);
        _ = await Assert.That(foreign.TryReceive(0, buffer, out _)).IsTrue();
        _ = await Assert.That(foreign.TryDecode(limit, out _, ClusterId)).IsFalse();
        var ticket = new ReplicaTransferTicket(in header, in baseline, 0);
        _ = await Assert.That(ticket.TryReceive(0, buffer, out _)).IsTrue();
        _ = await Assert.That(ticket.TryDecode(limit, out _)).IsFalse();
        _ = await Assert.That(ticket.TryDecode(limit, out _, Guid.NewGuid())).IsFalse();
        _ = await Assert.That(ticket.TryDecode(limit, out _, ClusterId)).IsTrue();
        return ticket.Snapshot;
    }
}
