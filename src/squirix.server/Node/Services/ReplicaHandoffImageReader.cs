using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Reads the exact staged image across chunk boundaries while fetching each retained chunk only once.</summary>
internal sealed class ReplicaHandoffImageReader
{
    private readonly IFollowerLog _log;
    private readonly ReplicaTargetStageState _stage;
    private readonly byte[] _prefix = new byte[ReplicaHandoffImageCodec.PrefixLength];
    private ReadOnlyMemory<byte> _chunk;
    private int _sequence;

    internal ReplicaHandoffImageReader(IFollowerLog log, ReplicaTargetStageState stage)
    {
        _log = log;
        _stage = stage;
    }

    internal static async ValueTask<ReadOnlyMemory<byte>> ReadChunkAsync(
        IFollowerLog log, ReplicaTargetStageState stage, int sequence, CancellationToken token)
    {
        var index = stage.ChunkIndexes[sequence];
        var read = await log.ReadEntriesAsync(index, 1, token).ConfigureAwait(false);
        if (!read.Retained || read.CommitIndex < index || read.Entries.Count != 1)
            throw new InvalidDataException("A committed stage is missing its WAL chunk.");

        var entry = read.Entries[0];
        var action = stage.IsPrecopy ? ReplicaTargetStageAction.PrecopyChunk : ReplicaTargetStageAction.Chunk;
        var matches = ReplicaTargetStageCodec.TryDecode(entry.PayloadSpan, entry.LogIndex, entry.Term, out var part) &&
                      part.Action == action && part.Intent == stage.Intent && part.SourceFreeze == stage.SourceFreeze &&
                      part.Sequence == sequence && entry.LogIndex == index;
        return matches ? part!.Payload : throw new InvalidDataException("A WAL chunk does not match the staged interval.");
    }

    internal async Task ValidateAsync(CancellationToken token)
    {
        var entries = new HashSet<(string Cache, string Key)>();
        var outcomes = new HashSet<(string Cache, string Operation)>();
        while (await ReadAsync(token).ConfigureAwait(false) is { } item)
        {
            if (item.Entry is { } entry)
            {
                if (!entries.Add((entry.CacheName, KeyInInterval(entry.CacheName, entry.Key.Span))))
                    throw new InvalidDataException("The interval image repeats a stored key.");
            }
            else if (item.Outcome is { } outcome)
            {
                _ = KeyInInterval(outcome.OperationScope, outcome.RoutingKey.Span);
                var barrier = _stage.SourceFreeze!.Value;
                if (!outcomes.Add((outcome.OperationScope, outcome.OperationId)) || outcome.LogIndex > barrier.Index ||
                    outcome.Term > barrier.Term || (outcome.LogIndex == barrier.Index && outcome.Term != barrier.Term))
                    throw new InvalidDataException("The interval image repeats an outcome or places it beyond the source freeze.");
            }
        }
    }

    internal async ValueTask<ReplicaHandoffImageItem?> ReadAsync(CancellationToken token)
    {
        if (!await ReadExactlyAsync(_prefix, true, token).ConfigureAwait(false))
            return null;

        var length = ReplicaHandoffImageCodec.CheckedLength(BinaryPrimitives.ReadInt32LittleEndian(_prefix));
        var body = GC.AllocateUninitializedArray<byte>(length);
        _ = await ReadExactlyAsync(body, false, token).ConfigureAwait(false);
        return ReplicaHandoffImageCodec.Decode(body);
    }

    private async ValueTask<bool> ReadExactlyAsync(Memory<byte> destination, bool atBoundary, CancellationToken token)
    {
        var wrote = 0;
        while (wrote < destination.Length)
        {
            if (_chunk.IsEmpty && !await NextChunkAsync(token).ConfigureAwait(false))
            {
                return wrote == 0 && atBoundary
                    ? false
                    : throw new InvalidDataException("The staged interval image ends inside an item.");
            }

            var count = Math.Min(_chunk.Length, destination.Length - wrote);
            _chunk[..count].CopyTo(destination[wrote..]);
            _chunk = _chunk[count..];
            wrote += count;
        }

        return true;
    }

    private async ValueTask<bool> NextChunkAsync(CancellationToken token)
    {
        if (_sequence >= _stage.ChunkIndexes.Count)
            return false;

        _chunk = await ReadChunkAsync(_log, _stage, _sequence, token).ConfigureAwait(false);
        _sequence++;
        return true;
    }

    private string KeyInInterval(string cache, ReadOnlySpan<byte> key)
    {
        return !HandoffInterval.Contains(_stage.Intent, cache, key)
            ? throw new InvalidDataException("An interval image item belongs outside its claimed bounds.")
            : Encoding.UTF8.GetString(key);
    }
}
