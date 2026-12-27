using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Recovery joins a compacted chunk prefix and the exact durable suffix without retaining the staged payload.</summary>
public sealed class RangeParticipantStageTests
{
    private static readonly HandoffLogPosition Freeze = new(7, 3);

    private static readonly RangeTransferIdentity Identity = new(
        Guid.NewGuid(),
        Guid.NewGuid(),
        Guid.NewGuid(),
        new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1),
        0,
        RangeBoundaryCodec.EndOfSpace,
        Guid.NewGuid(),
        1,
        1,
        null,
        null);

    /// <summary>A verified stage reads from byte zero and disappears when its lease closes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReplaysSnapshotAndCommittedTail(CancellationToken token)
    {
        var data = new byte[HandoffFields.ImageChunkBytes];
        data[^1] = 123;
        var first = Chunk(1, 0, data);
        var second = Chunk(2, 1, [9, 8, 7]);
        var digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, first.Digest), second.Digest);
        var seal = Seal(3, 2, digest);
        var activation = Activate(seal);
        var snapshot = Image(first);
        string file;
        await using (var stage = await RangeParticipantStage.RecoverAsync(snapshot, activation, ReadAsync, token))
        {
            var spill = await Assert.That(stage as RangeSpillStream).IsNotNull();
            file = spill.Name;
            _ = await Assert.That(stage.Position).IsEqualTo(0L);
            _ = await Assert.That(stage.Length).IsEqualTo(long.CreateChecked(data.Length) + 3);
            stage.Position = data.Length - 1;
            byte[] tail = [0, 0, 0, 0];
            await stage.ReadExactlyAsync(tail, token);
            _ = await Assert.That(tail.AsSpan().SequenceEqual(new byte[] { 123, 9, 8, 7 })).IsTrue();
        }

        _ = await Assert.That(File.Exists(file)).IsFalse();
        if (!OperatingSystem.IsWindows())
            _ = await Assert.That(Directory.Exists(Path.GetDirectoryName(file))).IsFalse();
        await RejectAsync(activation with { Digest = ReplicaTargetStageDigest.Empty });
        await RejectAsync(activation with { Freeze = new HandoffLogPosition(7, 4) });
        await RejectAsync(activation with { Identity = Identity with { Plan = Guid.NewGuid() } });
        return;

        Task<FollowerLogEntriesRead> ReadAsync(ulong index, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            return Task.FromResult(Entry(index == 2 ? second : seal, 3));
        }

        async Task RejectAsync(RangeTransferRecord command)
        {
            _ = await Assert.That(RecoverInvalidAsync()).Throws<InvalidDataException>();
            return;

            async Task RecoverInvalidAsync()
            {
                await using var unexpected = await RangeParticipantStage.RecoverAsync(snapshot, command, ReadAsync, token);
            }
        }
    }

    /// <summary>Only a committed seal can authorize a zero-length payload.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RequiresExactEmptySeal(CancellationToken token)
    {
        var empty = Seal(1, 0, ReplicaTargetStageDigest.Empty);
        var activation = Activate(empty);
        await using var stage = await RangeParticipantStage.RecoverAsync(null, activation, (_, _) => Task.FromResult(Entry(empty, 1)), token);
        _ = await Assert.That(stage.Length).IsEqualTo(0L);
        await using var restored = await RangeParticipantStage.RecoverAsync(Image(empty), activation, static (_, _) => throw new InvalidOperationException(), token);
        _ = await Assert.That(restored.Length).IsEqualTo(0L);
        await RejectAsync(Entry(empty, 0));
        await RejectAsync(Entry(empty, 1) with { Retained = false });
        await RejectAsync(Entry(empty, 1) with { Entries = [new FollowerLogEntry(1, 1, empty.Encode())] });
        return;

        async Task RejectAsync(FollowerLogEntriesRead prefix)
        {
            _ = await Assert.That(RecoverMissingAsync()).Throws<InvalidDataException>();
            return;

            async Task RecoverMissingAsync()
            {
                await using var unexpected = await RangeParticipantStage.RecoverAsync(null, activation, (_, _) => Task.FromResult(prefix), token);
            }
        }
    }

    /// <summary>Overwrites and cancellation leave the cursor at the last completed operation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SpillTracksCompletedOperations(CancellationToken token)
    {
        var stream = RangeParticipantStage.CreateSpill();
        await using (stream)
        {
            await stream.WriteAsync(new byte[] { 97, 98, 99, 100 }, token);
            _ = await Assert.That(stream.Seek(-2, SeekOrigin.End)).IsEqualTo(2L);
            stream.Write("XY"u8);
            _ = await Assert.That(stream.Length).IsEqualTo(4L);
            stream.SetLength(3);
            _ = await Assert.That(stream.Position).IsEqualTo(3L);
            _ = await Assert.That(stream.Seek(-2, SeekOrigin.Current)).IsEqualTo(1L);
            using var canceled = new CancellationTokenSource();
            await canceled.CancelAsync();
            byte[] bytes = [0, 0];
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(stream.WriteAsync(bytes, canceled.Token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(stream.Position).IsEqualTo(1L);
            await stream.ReadExactlyAsync(bytes, token);
            _ = await Assert.That(bytes.AsSpan().SequenceEqual("bX"u8)).IsTrue();
            _ = await Assert.That(stream.ReadByte()).IsEqualTo(-1);
        }

        _ = await Assert.That(stream.CanRead || stream.CanWrite || stream.CanSeek).IsFalse();
        _ = NodeExceptionAssert.For<ObjectDisposedException>().Throws(stream, static closed => _ = closed.Position);
    }

    private static RangeTransferRecord Activate(RangeTransferRecord seal) => seal with
    {
        Step = RangeTransferStep.Activate,
        Position = new HandoffLogPosition(seal.Position.Index + 1, 3),
        Decision = new HandoffLogPosition(8, 8),
    };

    private static RangeTransferRecord Chunk(ulong index, int sequence, byte[] payload) => new(
        Identity,
        new HandoffLogPosition(index, 2),
        RangeTransferStep.Chunk,
        Freeze,
        sequence,
        ReplicaTargetStageDigest.Hash(payload),
        payload);

    private static FollowerLogEntriesRead Entry(RangeTransferRecord record, ulong commit) => new(
        true,
        record.Position.Index - 1,
        record.Position.Index == 1 ? 0UL : 2UL,
        record.Position.Index > commit ? record.Position.Index : commit,
        commit,
        [new FollowerLogEntry(record.Position.Index, record.Position.Term, record.Encode())]);

    private static RangeGroupImage Image(RangeTransferRecord record) => new(Identity.Cluster, Identity.Target, 1, record.Position, [], [], [], [record.Encode()]);

    private static RangeTransferRecord Seal(ulong index, int count, string digest) => new(
        Identity,
        new HandoffLogPosition(index, 2),
        RangeTransferStep.Seal,
        Freeze,
        count,
        digest,
        Seal: new HandoffLogPosition(index, 2));
}
