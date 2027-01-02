using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Read;

/// <summary>Verified replay range and append position for one startup, before writer admission opens.</summary>
internal sealed class WalRecovery
{
    private readonly JournalSegment[] _segments;
    private readonly ulong _first;

    private WalRecovery(JournalSegment[] segments, ulong first, ulong cut, ulong next, int current, long used)
    {
        _segments = segments;
        _first = first;
        Cut = cut;
        NextSequence = next;
        Current = current;
        Used = used;
    }

    internal ulong Cut { get; }

    internal int Current { get; }

    internal ulong NextSequence { get; }

    internal long Used { get; }

    internal static byte[]? DedicatedFrame(ReadOnlyMemory<byte> entry)
    {
        // The scanner gives each block an immutable, non-pooled array. Above the group limit
        // the entry is the only one in that array, so retaining it cannot pin unrelated records.
        if (entry.Length <= PreparedWalBlock.MaxGroupBytes || !MemoryMarshal.TryGetArray(entry, out var segment))
            return null;

        var frame = segment.Array;
        return segment.Offset + segment.Count == frame?.Length ? frame : null;
    }

    internal static WalRecovery Prepare(string directory, State manifest, List<JournalRepair> repairs, CancellationToken token)
    {
        var current = manifest.CurrentJournal;
        var floor = manifest.LastSnapshot?.ReplayFromJournalSegment ?? 1;
        var cut = manifest.LastSnapshot?.LastAppliedSequence ?? 0;
        if (floor < 1 || floor > current || cut == ulong.MaxValue)
            throw new InvalidDataException("Invalid WAL snapshot boundary.");

        var segments = ReplayRange(directory, floor, token);
        if (segments.Length == 0 && IsEmpty(manifest, cut))
            return new WalRecovery(segments, 1, 0, 1, 1, 0);

        var pending = ValidateRange(ref segments, current, floor, directory);
        Action<ulong, ulong> check = (start, end) =>
        {
            token.ThrowIfCancellationRequested();
            if (start <= cut && end > cut)
                throw new InvalidDataException("Snapshot splits a WAL group.");
        };
        var first = floor == 1 ? 1UL : ReadFloor(segments[0], cut);
        var next = first;
        long used = 0;
        long original = 0;
        var restore = false;
        foreach (var segment in segments)
        {
            token.ThrowIfCancellationRequested();
            using var stream = Open(segment);
            original = stream.Length;
            var active = segment.Index == current;
            var result = ScanSegment(stream, segment.Path, next, active, check, out restore);

            next = result.NextSequence;
            used = result.ValidBytes;
        }

        if (next <= cut || next < manifest.NextSequence)
            throw new InvalidDataException("WAL ends before its published checkpoint.");

        token.ThrowIfCancellationRequested();
        if (restore || used < original)
            Repair(segments[^1].Path, original, used, repairs, restore);
        if (pending != null)
            RewriteTarget(pending, repairs);

        return new WalRecovery(segments, first, cut, next, current, used);
    }

    internal static IEnumerable<JournalRecord> ReadPrefix(string directory, SnapshotRef? basis, int lastSegment, ulong through, CancellationToken token)
    {
        var cut = basis?.LastAppliedSequence ?? 0;
        var floor = basis?.ReplayFromJournalSegment ?? 1;
        if (through < cut || floor < 1 || floor > lastSegment)
            throw new InvalidDataException("Invalid incremental snapshot range.");

        if (cut == through)
            yield break;

        var next = floor == 1 ? 1UL : ReadFloor(new JournalSegment { Path = JournalPaths.BuildSegmentPath(directory, floor), Index = floor }, cut);
        for (var index = floor; index <= lastSegment; index++)
        {
            token.ThrowIfCancellationRequested();
            using var stream = new WalInput(JournalPaths.BuildSegmentPath(directory, index));
            if (!WalBlockScanner.ReadSegmentHeader(stream))
                throw new InvalidDataException("Missing WAL segment header.");

            while (stream.Position < stream.Length)
            {
                token.ThrowIfCancellationRequested();
                var group = ReadRequired(stream, next);
                var end = group[^1].Sequence;
                foreach (var record in SelectGroup(group, cut, through))
                    yield return record;

                if (end == through)
                    yield break;

                next = checked(end + 1);
            }
        }

        throw new InvalidDataException("Missing applied WAL prefix.");
    }

    internal IEnumerable<JournalRecord> Replay(CancellationToken token)
    {
        var next = _first;
        foreach (var segment in _segments)
        {
            token.ThrowIfCancellationRequested();
            using var stream = Open(segment);
            var limit = segment.Index == Current ? Used : stream.Length;
            ValidateLength(stream, limit);

            while (stream.Position < limit)
            {
                token.ThrowIfCancellationRequested();
                var records = ReadRequired(stream, next);
                next += Convert.ToUInt64(records.Length);
                foreach (var record in records)
                {
                    if (record.Sequence > Cut)
                        yield return record;
                }
            }
        }

        if (next != NextSequence)
            throw new InvalidDataException("WAL replay did not reach the verified prefix.");
    }

    private static JournalRecord[] SelectGroup(JournalRecord[] group, ulong cut, ulong through)
    {
        var selected = group[0].Sequence > cut ? group : [];
        return (group[0].Sequence <= cut && group[^1].Sequence > cut) || group[^1].Sequence > through
            ? throw new InvalidDataException("Incremental snapshot splits a WAL group.")
            : selected;
    }

    private static bool IsEmpty(State manifest, ulong cut) => manifest is { CurrentJournal: 1, NextSequence: 1 } && cut == 0;

    private static JournalSegment[] ReplayRange(string directory, int floor, CancellationToken token)
    {
        var all = JournalReader.EnumerateSegments(directory, 1, true);
        var skip = 0;
        while (skip < all.Length && all[skip].Index < floor)
        {
            token.ThrowIfCancellationRequested();
            using var covered = Open(all[skip]);
            if (!WalBlockScanner.ReadSegmentHeader(covered))
                throw new InvalidDataException($"Missing WAL header in covered segment '{all[skip].Path}'.");

            skip++;
        }

        return skip == 0 ? all : all[skip..];
    }

    private static JournalRecord[] ReadRequired(WalInput stream, ulong next)
    {
        var records = WalBlockScanner.ReadNext(stream, next);
        return records ?? ThrowHelper.Throw<JournalRecord[]>(new InvalidDataException("WAL group disappeared during recovery."));
    }

    private static void ValidateLength(WalInput stream, long limit)
    {
        if (stream.Length != limit || (limit > 0 && !WalBlockScanner.ReadSegmentHeader(stream)))
            throw new InvalidDataException("WAL changed during recovery.");
    }

    private static WalInput Open(JournalSegment segment) => new(segment.Path);

    private static JournalSegment? ValidateRange(ref JournalSegment[] segments, int current, int floor, string directory)
    {
        var count = current - floor + 1;
        if (segments.Length < count || segments.Length - count > 1)
            throw new InvalidDataException("Missing or unexpected WAL segment.");

        for (var i = 0; i < segments.Length; i++)
        {
            var segment = segments[i];
            if (segment.Index != Convert.ToInt64(floor) + i || !string.Equals(segment.Path, JournalPaths.BuildSegmentPath(directory, segment.Index), StringComparison.Ordinal))
                throw new InvalidDataException("Non-contiguous or noncanonical WAL segment.");
        }

        JournalSegment? pending = null;
        if (segments.Length > count)
        {
            using var target = Open(segments[count]);
            if (target.Length < WalBlockHeader.Segment.Length)
                pending = segments[count];
            else
                _ = WalBlockScanner.ReadSegmentHeader(target);
            if (target.Length > WalBlockHeader.Segment.Length)
                throw new InvalidDataException("Unpublished WAL segment contains data.");
            Array.Resize(ref segments, count);
        }

        return pending;
    }

    private static ulong ReadFloor(JournalSegment segment, ulong cut)
    {
        using var stream = Open(segment);
        stream.Position = WalBlockHeader.Segment.Length;
        if (stream.Length - stream.Position < WalBlockHeader.Size)
            return cut + 1;

        Span<byte> header = stackalloc byte[12];
        stream.ReadExactly(header);
        var first = BinaryPrimitives.ReadUInt64LittleEndian(header[4..]);
        return first <= cut + 1 ? first : throw new InvalidDataException("Gap after WAL snapshot.");
    }

    private static (ulong NextSequence, long ValidBytes) ScanSegment(
        WalInput stream,
        string path,
        ulong next,
        bool active,
        Action<ulong, ulong> check,
        out bool restore)
    {
        try
        {
            restore = false;
            if (active && stream.Length > WalBlockHeader.Segment.Length)
            {
                Span<byte> header = stackalloc byte[WalBlockHeader.Segment.Length];
                stream.ReadExactly(header);
                restore = header[^1] == WalBlockHeader.Segment[^1] && !header.SequenceEqual(WalBlockHeader.Segment);
            }

            var result = WalBlockScanner.Validate(stream, next, active, check, restore);
            return (!active || restore) && result.NextSequence == next
                ? throw new InvalidDataException("Expected an intact WAL block.")
                : (result.NextSequence, result.ValidBytes);
        }
        catch (InvalidDataException error)
        {
            throw new InvalidDataException($"Invalid WAL segment '{path}'. {error.Message}", error);
        }
    }

    private static void RewriteTarget(JournalSegment target, List<JournalRepair> repairs)
    {
        using var writer = JournalSegmentWriterFactory.Create();
        writer.OpenSegment(target.Path, true);
        var original = writer.Length;
        if (original >= WalBlockHeader.Segment.Length)
            throw new InvalidDataException("WAL target changed before repair.");

        writer.Write(WalBlockHeader.Segment, 0);
        writer.FlushToDisk();
        repairs.Add(new JournalRepair(target.Path, JournalRepairKind.TornCreationHeaderRewritten, original, original));
    }

    private static void Repair(string path, long original, long used, List<JournalRepair> repairs, bool restore)
    {
        using var writer = JournalSegmentWriterFactory.Create();
        writer.OpenSegment(path, true);
        if (writer.Length != original)
            throw new InvalidDataException("WAL changed before repair.");

        if (restore)
        {
            writer.Write(WalBlockHeader.Segment, 0);
            repairs.Add(new JournalRepair(path, JournalRepairKind.HeaderRestored, original, 0));
        }

        if (used == original)
        {
            writer.FlushToDisk();
            return;
        }

        writer.Truncate(used);
        writer.FlushToDisk();
        repairs.Add(new JournalRepair(path, JournalRepairKind.TornTailTruncated, original, original - used));
    }
}
