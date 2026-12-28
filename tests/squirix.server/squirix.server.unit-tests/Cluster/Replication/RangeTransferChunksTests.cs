using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Checks bounded participant replay and speculative image reuse.</summary>
public sealed class RangeTransferChunksTests
{
    private static readonly HandoffLogPosition FencePosition = new(80, 5);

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

    private static readonly RangeTransferRecord Fence = new(Identity, FencePosition, RangeTransferStep.Freeze, FencePosition, 0, ReplicaTargetStageDigest.Empty);

    /// <summary>Failed or cancelled staging must drain the outstanding borrowed read before the caller regains the stream.</summary>
    /// <param name="cancel">Cancel the caller instead of failing the append.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="IOException">The simulated append fails.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task FailedAppendDrainsPendingRead(bool cancel, CancellationToken token)
    {
        await using var source = new BlockingSecondRead();
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        var calls = 0;
        var transfer = RangeTransferChunks.SendAsync(Fence, source, source.Length, (_, _, _, cancellation) => RejectAsync(cancellation), timeout.Token, 3).AsTask();
        if (cancel)
            _ = await NodeAsyncAssert.ThrowsAsync<OperationCanceledException>(transfer, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        else
            _ = await NodeAsyncAssert.ThrowsAsync<IOException>(transfer, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(calls).IsEqualTo(1);
        _ = await Assert.That(source.Drained).IsTrue();
        return;

        async ValueTask RejectAsync(CancellationToken cancellation)
        {
            calls++;
            if (cancel)
            {
                await timeout.CancelAsync();
                cancellation.ThrowIfCancellationRequested();
            }

            throw new IOException("Append rejected.");
        }
    }

    /// <summary>A blocked append permits exactly the configured lookahead and retains its own bytes.</summary>
    /// <param name="readAhead">Additional source frames allowed.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(1)]
    [Arguments(3)]
    public async Task ReadAheadPreservesBorrowedFrameAndOrder(int readAhead, CancellationToken token)
    {
        const int size = HandoffFields.ImageChunkBytes;
        var image = new byte[(5 * size) + 1];
        for (var i = 0; i < 6; i++)
            image[i * size] = byte.CreateChecked(i + 1);
        await using var source = new MemoryStream(image);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var transfer = RangeTransferChunks.SendAsync(Fence, source, image.Length, SendAsync, token, readAhead);
        var started = calls;
        var consumed = source.Position;
        release.SetResult();
        var result = await transfer;
        _ = await Assert.That(started).IsEqualTo(1);
        _ = await Assert.That(consumed).IsEqualTo((readAhead + 1L) * size);
        _ = await Assert.That(calls).IsEqualTo(6);
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(result, result, source, token)).IsTrue();
        return;

        async ValueTask SendAsync(int sequence, ReadOnlyMemory<byte> bytes, string hash, CancellationToken cancellation)
        {
            var expected = calls++;
            await release.Task.WaitAsync(cancellation);
            _ = await Assert.That(sequence).IsEqualTo(expected);
            _ = await Assert.That(bytes.Span[0]).IsEqualTo(byte.CreateChecked(expected + 1));
            _ = await Assert.That(hash).IsEqualTo(ReplicaTargetStageDigest.Hash(bytes.Span));
        }
    }

    /// <summary>The gated WAL read must include the same anchor and exact committed source fence.</summary>
    [Test]
    public async Task RejectsMissingOrReplacedSuffix()
    {
        var anchor = new HandoffLogPosition(79, 4);
        var entry = new FollowerLogEntry(80, 5, Fence.Encode());
        var prefix = new FollowerLogEntriesRead(true, 79, 4, 80, 80, [entry]);
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in prefix, anchor, Fence)).IsNotNull();
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(prefix with { PrevLogTerm = 3 }, anchor, Fence)).IsNull();
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(prefix with { CommitIndex = 79 }, anchor, Fence)).IsNull();
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(prefix with { Entries = [] }, anchor, Fence)).IsNull();
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(prefix with { Retained = false }, anchor, Fence)).IsNull();
        var replaced = Fence with { Identity = Identity with { Attempt = Guid.NewGuid() } };
        _ = await Assert.That(RangeLogSuffix.ValidateSuffix(in prefix, anchor, replaced)).IsNull();
    }

    /// <summary>A valid prefix cannot be sealed as a complete export even if the target supplies a matching prefix hash.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsTruncatedAndDamagedStages(CancellationToken token)
    {
        await using var source = new MemoryStream([1, 2, 3]);
        var manifest = await RangeTransferChunks.SendAsync(Fence, source, 3, static (_, _, _, _) => ValueTask.CompletedTask, token);
        await using var stage = new MemoryStream();
        var receiver = new RangeTransferChunks(Fence, stage);
        var empty = Seal(manifest with { Count = 0, Digest = ReplicaTargetStageDigest.Empty });
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            receiver.VerifyAsync(manifest, empty, empty.Position, token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);

        receiver = new RangeTransferChunks(Fence, stage);
        var chunk = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(1, 2),
            RangeTransferStep.Chunk,
            FencePosition,
            0,
            ReplicaTargetStageDigest.Hash(source.ToArray()),
            source.ToArray());
        await receiver.AppendAsync(chunk, chunk.Position, token);
        stage.Position = 1;
        stage.WriteByte(0xff);
        var seal = Seal(manifest);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            receiver.VerifyAsync(manifest, seal, seal.Position, token),
            TimeSpan.FromSeconds(5),
            TimeProvider.System,
            token);
        await using var shortStream = new MemoryStream([1]);
        var truncated = RangeTransferChunks.SendAsync(Fence, shortStream, 2, static (_, _, _, _) => ValueTask.CompletedTask, token);
        _ = await NodeAsyncAssert.ThrowsAsync<EndOfStreamException>(truncated.AsTask(), TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }

    /// <summary>Chunk boundaries stay bounded even for an item that spans several frames.</summary>
    /// <param name="length">Length of the pinned image.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0)]
    [Arguments((2 * HandoffFields.ImageChunkBytes) + 1)]
    public async Task RequiresExactPinnedGeneration(int length, CancellationToken token)
    {
        var bytes = new byte[length];
        if (length > 0)
            bytes[^1] = 0xff;
        await using var source = new MemoryStream(bytes, false);
        await using var stage = new MemoryStream();
        var receiver = new RangeTransferChunks(Fence, stage);
        var manifest = await RangeTransferChunks.SendAsync(Fence, source, length, AppendAsync, token);
        _ = await Assert.That(manifest.Count).IsEqualTo(length == 0 ? 0 : 3);
        var seal = Seal(manifest);
        await receiver.VerifyAsync(manifest, seal, seal.Position, token);
        _ = await Assert.That(stage.ToArray().AsSpan().SequenceEqual(bytes)).IsTrue();
        var foreign = manifest with { Identity = Identity with { Attempt = Guid.NewGuid() } };
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, foreign, stage, token)).IsFalse();
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest with { Freeze = new HandoffLogPosition(80, 6) }, stage, token)).IsFalse();
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest, stage, token)).IsTrue();
        stage.WriteByte(42);
        _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest, stage, token)).IsFalse();
        return;

        async ValueTask AppendAsync(int sequence, ReadOnlyMemory<byte> chunk, string digest, CancellationToken cancellation)
        {
            _ = await Assert.That(chunk.Length <= HandoffFields.ImageChunkBytes).IsTrue();
            var position = new HandoffLogPosition(ulong.CreateChecked(sequence) + 1, 2);
            var record = new RangeTransferRecord(Identity, position, RangeTransferStep.Chunk, FencePosition, sequence, digest, chunk);
            await receiver.AppendAsync(record, position, cancellation);
        }
    }

    private static RangeTransferRecord Seal(RangeTransferManifest manifest)
    {
        var seal = new HandoffLogPosition(ulong.CreateChecked(manifest.Count) + 1, 2);
        return new RangeTransferRecord(Identity, seal, RangeTransferStep.Seal, FencePosition, manifest.Count, manifest.Digest, Seal: seal);
    }

    private sealed class BlockingSecondRead : MemoryStream
    {
        internal BlockingSecondRead()
            : base(new byte[(3 * HandoffFields.ImageChunkBytes) + 1])
        {
        }

        internal bool Drained { get; private set; }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            if (Position == 0)
                return await base.ReadAsync(buffer, cancellationToken);

            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
                return 0;
            }
            finally
            {
                Drained = true;
            }
        }
    }
}
