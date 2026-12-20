using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Recovery joins a compacted chunk prefix and the exact durable suffix without retaining the staged payload.</summary>
public sealed class RangeParticipantStageTests
{
    private static readonly RangeTransferIdentity Identity = new(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(),
        new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1),
        0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1, 1, null, null);
    private static readonly HandoffLogPosition Freeze = new(7, 3);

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
        await using (var stage = await RangeParticipantStage.RecoverAsync(snapshot, activation, Read, token))
        {
            file = ((FileStream)stage).Name;
            _ = await Assert.That(stage.Position).IsEqualTo(0L);
            _ = await Assert.That(stage.Length).IsEqualTo((long)data.Length + 3);
            stage.Position = data.Length - 1;
            var tail = new byte[4];
            await stage.ReadExactlyAsync(tail, token);
            _ = await Assert.That(tail.AsSpan().SequenceEqual(new byte[] { 123, 9, 8, 7 })).IsTrue();
        }

        _ = await Assert.That(File.Exists(file)).IsFalse();
        await RejectAsync(activation with { Digest = ReplicaTargetStageDigest.Empty });
        await RejectAsync(activation with { Freeze = new(7, 4) });
        await RejectAsync(activation with { Identity = Identity with { Plan = Guid.NewGuid() } });

        Task<FollowerLogEntriesRead> Read(ulong index, CancellationToken _) =>
            Task.FromResult(Entry(index == 2 ? second : seal, 3));

        async Task RejectAsync(RangeTransferRecord command)
        {
            _ = await Assert.That(async () =>
            {
                await using var unexpected = await RangeParticipantStage.RecoverAsync(snapshot, command, Read, token);
            }).Throws<InvalidDataException>();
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
        await using var restored = await RangeParticipantStage.RecoverAsync(Image(empty), activation, (_, _) => throw new InvalidOperationException(), token);
        _ = await Assert.That(restored.Length).IsEqualTo(0L);
        await RejectAsync(Entry(empty, 0));
        await RejectAsync(Entry(empty, 1) with { Retained = false });
        await RejectAsync(Entry(empty, 1) with { Entries = [new FollowerLogEntry(1, 1, empty.Encode())] });

        async Task RejectAsync(FollowerLogEntriesRead prefix)
        {
            _ = await Assert.That(async () =>
            {
                await using var unexpected = await RangeParticipantStage.RecoverAsync(null, activation, (_, _) => Task.FromResult(prefix), token);
            }).Throws<InvalidDataException>();
        }
    }

    private static RangeGroupImage Image(RangeTransferRecord record) =>
        new(Identity.Cluster, Identity.Target, 1, record.Position, [], [], [], [record.Encode()]);

    private static RangeTransferRecord Chunk(ulong index, int sequence, byte[] payload) =>
        new(Identity, new(index, 2), RangeTransferStep.Chunk, Freeze, sequence, ReplicaTargetStageDigest.Hash(payload), payload);

    private static RangeTransferRecord Seal(ulong index, int count, string digest) =>
        new(Identity, new(index, 2), RangeTransferStep.Seal, Freeze, count, digest, Seal: new(index, 2));

    private static RangeTransferRecord Activate(RangeTransferRecord seal) =>
        seal with { Step = RangeTransferStep.Activate, Position = new(seal.Position.Index + 1, 3), Decision = new(8, 8) };

    private static FollowerLogEntriesRead Entry(RangeTransferRecord record, ulong commit) =>
        new(true, record.Position.Index - 1, record.Position.Index == 1 ? 0UL : 2UL, record.Position.Index > commit ? record.Position.Index : commit, commit,
            [new FollowerLogEntry(record.Position.Index, record.Position.Term, record.Encode())]);
}
