using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.HandoffPrecopyTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Tests provisional manifests and committed suffixes across exporter changes.</summary>
public sealed class HandoffGenerationTests
{
    /// <summary>Exports only the sealed generation plus its suffix, including maintenance across an exporter replacement.</summary>
    /// <param name="evict">Whether to evict instead of expiring the second key.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ExporterRejectsMixedGeneration(bool evict, CancellationToken token)
    {
        using var directory = new TempDirectory("precopy-generation");
        FollowerLogEntry[] before =
        [
            Mutation(1, 1, 10),
            Mutation(2, 1, 20, "{123456789}b"),
            Mutation(3, 1, 30, "{123456789}c"),
            Mutation(4, 1, 40, "{123456789}d"),
            DeletePair(5, 1),
        ];
        var first = ImageBytes(10, 1);
        var second = ImageBytes(20, 2, "{123456789}b");
        var marker = Stage(new(6, 1), ReplicaTargetStageAction.BeginPrecopy, new HandoffLogPosition(5, 1)) with { SourceImage = true };
        var part = marker with { Position = new(7, 1), Action = ReplicaTargetStageAction.PrecopyChunk, Payload = first };
        var overwrite = Mutation(8, 1, 15);
        await using (var source = Open(directory, Source))
        {
            await source.OpenSeededAsync(token);
            await AppendAsync(source, [.. before, Entry(marker), Entry(part), overwrite], token);
        }

        await using var successor = Open(directory, Source);
        await successor.OpenAsync(token);
        var digest = ReplicaTargetStageDigest.Extend(Digest(first), ReplicaTargetStageDigest.Hash(second));
        var tail = part with { Position = new(9, 2), Sequence = 1, Payload = second };
        var seal = marker with { Position = new(10, 2), Action = ReplicaTargetStageAction.PrecopySeal, Sequence = 2, Digest = digest };
        var maintenance = evict ? EvictSecond(11) : Expiration(11, 2);
        var insert = Mutation(12, 2, 50, "{123456789}e");
        var latest = Mutation(13, 2, 19);
        var fence = new ReplicaSourceHandoffRecord(1, HandoffPrecopyTests.Cluster, new(14, 2), ReplicaSourceHandoffAction.Freeze, Intent);
        var freeze = new FollowerLogEntry(14, 2, ReplicaSourceHandoffCodec.Encode(fence));
        await AppendAsync(successor, [Entry(tail), Entry(seal), maintenance, insert, latest, freeze], token);
        await VerifyGenerationAsync(successor, fence, [.. before, overwrite, maintenance, insert, latest], token);
    }

    /// <summary>An ignored duplicate cannot stand in for the accepted chunk even with a matching sequence.</summary>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    public async Task DuplicateCannotReplaceSealedChunk(CancellationToken token)
    {
        using var directory = new TempDirectory("duplicate-chunk");
        await using var source = Open(directory, Source);
        await source.OpenSeededAsync(token);
        var first = ImageBytes(10, 1);
        var marker = Stage(new(2, 1), ReplicaTargetStageAction.BeginPrecopy, new HandoffLogPosition(1, 1)) with { SourceImage = true };
        var chunk = marker with { Position = new(3, 1), Action = ReplicaTargetStageAction.PrecopyChunk, Payload = first };
        var duplicate = chunk with { Position = new(4, 1), Payload = ImageBytes(99, 1) };
        var seal = marker with { Position = new(5, 1), Action = ReplicaTargetStageAction.PrecopySeal, Sequence = 1, Digest = Digest(first) };
        var fence = new ReplicaSourceHandoffRecord(1, HandoffPrecopyTests.Cluster, new(6, 1), ReplicaSourceHandoffAction.Freeze, Intent);
        var freeze = new FollowerLogEntry(6, 1, ReplicaSourceHandoffCodec.Encode(fence));
        await AppendAsync(source, [Mutation(1, 1, 10), Entry(marker), Entry(chunk), Entry(duplicate), Entry(seal), freeze], token);
        IFollowerLog log = source;
        var stored = (await log.ReadPrecopyStageAsync(Slot, 6, token))!;
        _ = await Assert.That(await HandoffPrecopy.CoversFenceAsync(log, stored, fence, 6, token)).IsTrue();
        var substituted = stored with { ChunkIndexes = [4] };
        _ = await Assert.That(await HandoffPrecopy.CoversFenceAsync(log, substituted, fence, 6, token)).IsFalse();
    }

    private static FollowerLogEntry EvictSecond(ulong index)
    {
        var insertion = Mutation(index, 2, 49, "{123456789}e");
        var record = ReplicaLogCodec.DecodeBorrowed(insertion.Payload)!.Value with { EvictedKey = "{123456789}b" };
        return new FollowerLogEntry(index, 2, ReplicaLogCodec.Encode(in record));
    }

    private static async Task VerifyGenerationAsync(
        IFollowerLog log, ReplicaSourceHandoffRecord fence, FollowerLogEntry[] history, CancellationToken token)
    {
        var image = (await log.ReadPrecopyStageAsync(Slot, 14, token))!;
        var mixed = image with { Digest = Digest(ImageBytes(99, 2)) };
        var swapped = image with { ChunkIndexes = [9, 7] };
        _ = await Assert.That(await ReplicaPrecopyReplay.RecoverAsync(log, mixed, fence, 14, token)).IsNull();
        _ = await Assert.That(await ReplicaPrecopyReplay.RecoverAsync(log, swapped, fence, 14, token)).IsNull();
        _ = await Assert.That(await ReplicaPrecopyReplay.RecoverAsync(log, image, fence, 13, token)).IsNull();
        var replay = await ReplicaPrecopyReplay.RecoverAsync(log, image, fence, 14, token);
        _ = await Assert.That(replay).IsNotNull();
        await VerifyReplayedStateAsync(replay!, history, token);
        var evidence = $"precopy L={image.SourceFreeze} F={fence.Position} digest={image.Digest} chunks={image.ChunkIndexes[0]},{image.ChunkIndexes[1]} seal={image.Ready} suffix=6..14";
        await Console.Out.WriteLineAsync(evidence.AsMemory(), token);
    }
}
