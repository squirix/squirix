using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks bounded source read-ahead and exact durable acknowledgements during handoff.</summary>
public sealed class HandoffChunkWindowTests
{
    private static readonly HandoffLogPosition Freeze = new(12, 2);
    private static readonly HandoffLogPosition Ready = new(19, 2);
    private static readonly ReadOnlyMemory<byte>[] Chunks =
    [
        new byte[] { 1 },
        new byte[] { 2 },
        new byte[] { 3 },
        new byte[] { 4 },
        new byte[] { 5 },
    ];

    /// <summary>Read-ahead overlaps staging, but only a contiguous durable prefix can become a complete image.</summary>
    /// <param name="badProof">Whether to acknowledge a different barrier on the second chunk.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BoundedReadsAndDurablePrefix(bool badProof, CancellationToken token)
    {
        var flow = new Transfer(badProof);
        var source = new HandoffPeerReceipt { Freeze = Freeze, Ready = Ready, Chunks = Chunks.Length, Digest = Digest(Chunks.Length) };
        var prefix = new HandoffPeerReceipt { Freeze = Freeze, Chunks = 1, Digest = Digest(1) };
        var copied = await CatalogHandoffChunkWindow.CopyAsync(source, prefix, flow.ReadAsync, flow.StageAsync, token);

        _ = await Assert.That(copied).IsEqualTo(!badProof);
        _ = await Assert.That(flow.MaximumBuffered).IsEqualTo(4);
        _ = await Assert.That(flow.Staged).IsEqualTo(badProof ? 1 : 4);
    }

    private static string Digest(int count)
    {
        var digest = ReplicaTargetStageDigest.Empty;
        for (var i = 0; i < count; i++)
            digest = ReplicaTargetStageDigest.Extend(digest, ReplicaTargetStageDigest.Hash(Chunks[i].Span));

        return digest;
    }

    private sealed class Transfer
    {
        private readonly bool _badProof;
        private int _reads;

        internal Transfer(bool badProof)
        {
            _badProof = badProof;
        }

        internal int Staged { get; private set; }

        internal int MaximumBuffered { get; private set; }

        internal Task<HandoffPeerReceipt?> ReadAsync(int sequence, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            _reads++;
            MaximumBuffered = Math.Max(MaximumBuffered, _reads - Staged);
            return Task.FromResult<HandoffPeerReceipt?>(new() { Position = Ready, Freeze = Freeze, Bytes = Chunks[sequence] });
        }

        internal async Task<HandoffPeerReceipt?> StageAsync(int sequence, HandoffPeerReceipt chunk, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            _ = await Assert.That(sequence).IsEqualTo(Staged + 1);
            _ = await Assert.That(chunk.Bytes.Span.SequenceEqual(Chunks[sequence].Span)).IsTrue();
            Staged++;
            return new HandoffPeerReceipt
            {
                Position = new HandoffLogPosition(ulong.CreateChecked(sequence + 3), 7),
                Freeze = _badProof ? new HandoffLogPosition(12, 1) : Freeze,
                Digest = Digest(sequence + 1),
                Chunks = sequence + 1,
            };
        }
    }
}
