using System;
using System.Buffers;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Codec;
using static Squirix.Server.Storage.Replication.HandoffWalFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>Encodes retired staging attempts after the bytes no longer need their WAL prefix.</summary>
internal static class ReplicaTargetStageCheckpoint
{
    private const byte AbortsOnlyVersion = 1;
    private const byte Version = 2;

    internal static byte[] Pack(ImmutableSortedDictionary<int, ReplicaTargetStageState> stages)
    {
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(Version);
        writer.ItemCount(stages.Count, RedisHashSlot.Count);
        foreach (var stage in stages.Values)
        {
            if (!stage.IsTerminal)
                throw new InvalidDataException("A live stage must retain its WAL prefix.");

            WriteIntent(ref writer, stage.Intent);
            WritePosition(ref writer, stage.LastPosition);
            writer.Unsigned(stage.AbortIndex);
            if (!stage.IsAborted)
            {
                writer.Unsigned(stage.ActivationDecisionIndex);
                WritePosition(ref writer, stage.SourceFreeze!.Value);
                WritePosition(ref writer, stage.Ready!.Value);
                writer.Unsigned(ulong.CreateChecked(stage.ChunkCount));
                writer.Text(stage.Digest);
            }
        }

        return WireReader.CopyBytes(buffer.WrittenSpan);
    }

    internal static bool TryUnpack(ReadOnlySpan<byte> image, string group, ulong index, ulong term, out ImmutableSortedDictionary<int, ReplicaTargetStageState> stages)
    {
        stages = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty;
        if (!Guid.TryParseExact(group, "N", out var target))
            return false;

        try
        {
            var reader = new WireReader(image);
            var version = reader.Byte();
            if (version is not (AbortsOnlyVersion or Version))
                return false;

            var count = reader.ItemCount(RedisHashSlot.Count);
            var result = stages.ToBuilder();
            for (var offset = 0; offset < count; offset++)
            {
                var decoded = ReadStage(ref reader, target, index, term, version);
                if (decoded == null || !result.TryAdd(decoded.Intent.Slot, decoded))
                    return false;
            }

            if (reader.Remaining != 0)
                return false;

            stages = result.ToImmutable();
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or DecoderFallbackException or OverflowException)
        {
            return false;
        }
    }

    private static ReplicaTargetStageState? ReadStage(ref WireReader reader, Guid group, ulong index, ulong term, byte version)
    {
        var intent = ReadIntent(ref reader);
        var position = ReadPosition(ref reader);
        var abort = reader.Unsigned();
        if (!intent.IsValid() || (intent.Target != group && intent.Source != group) || !position.IsValid() || position.Index > index || position.Term > term ||
            (position.Index == index && position.Term != term))
            return null;

        if (abort != 0 || version == AbortsOnlyVersion)
            return abort > intent.AttemptIndex ? new ReplicaTargetStageState(intent, null, 0, position, 0, ReplicaTargetStageDigest.Empty, null, abort) : null;

        var decision = reader.Unsigned();
        var freeze = ReadPosition(ref reader);
        var ready = ReadPosition(ref reader);
        var chunks = int.CreateChecked(reader.Unsigned());
        var digest = reader.Text();
        var valid = decision > intent.AttemptIndex && freeze.IsValid() && ready.IsValid() && position.Follows(in ready) &&
                    digest.Length == 64 && HandoffBoundary.IsHex(digest);
        return valid
            ? new ReplicaTargetStageState(intent, freeze, 0, position, chunks, digest, ready, ActivationDecisionIndex: decision)
            : null;
    }
}
