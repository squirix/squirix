using System;
using System.IO;
using System.Threading;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Publishes each roll before the first block and owns disk accounting on the WAL thread.</summary>
internal sealed class WalSegmentStore
{
    private readonly string _directory;
    private readonly Action<Exception> _latch;
    private readonly Ledger _ledger;
    private readonly Action _published;
    private readonly WalReadyQueue _queue;
    private int _count;
    private int _current;
    private int _pending;
    private long _precreated;
    private long _committed;
    private long _active;
    private bool _missing;

    internal WalSegmentStore(string directory, Ledger ledger, WalReadyQueue queue, WalRecovery recovery)
    {
        _directory = directory;
        _ledger = ledger;
        _queue = queue;
        _latch = queue.Latch;
        _published = Published;
        _current = recovery.Current;
        Recovery = recovery;
    }

    internal int Count => Volatile.Read(ref _count);

    internal int MaxSegments { get; init; } = int.MaxValue;

    internal Action<int, int, double>? Committed { get; init; }

    internal int Current => Volatile.Read(ref _current);

    internal bool Publishing => _pending != 0;

    internal WalRecovery Recovery { get; }

    internal void Attach(IJournalSegmentWriter file)
    {
        long bytes = 0;
        foreach (var segment in JournalReader.EnumerateSegments(_directory, 1, true))
        {
            _count++;
            var length = new FileInfo(segment.Path).Length;
            bytes = checked(bytes + length);
            if (segment.Index > _current)
                _precreated = length;
        }

        _committed = bytes;
        _active = Recovery.Used;
        _missing = !File.Exists(JournalPaths.BuildSegmentPath(_directory, _current));
        _queue.RestoreDisk(bytes);
        UpdateCeiling();
        _ledger.CapacityResync.AttachWake(_queue.Notify);
        if (Recovery.Used == 0)
            return;

        file.OpenSegment(JournalPaths.BuildSegmentPath(_directory, _current), true);
        if (file.Length != Recovery.Used)
            throw new InvalidDataException("WAL changed after replay.");
    }

    internal void Reclaim()
    {
        if (_ledger.CapacityResync.TryTake(out var deleted, out var bytes))
        {
            _ = Interlocked.Add(ref _count, -deleted);
            _committed -= bytes;
            if (!Publishing)
                UpdateCeiling();
            _queue.ReclaimDisk(bytes);
        }
    }

    internal void RecordCommit(int records, int bytes, long used, bool created, double milliseconds)
    {
        _committed += bytes + (created ? WalBlockHeader.Segment.Length : 0);
        _active = used;
        _missing = false;
        UpdateCeiling();
        Committed?.Invoke(records, bytes, milliseconds);
    }

    internal bool TryOpen(IJournalSegmentWriter file, ulong first, bool roll)
    {
        if (Publishing)
        {
            if (Current != _pending)
                return false;

            _pending = 0;
            return true;
        }

        var index = roll ? checked(_current + 1) : _current;
        var path = JournalPaths.BuildSegmentPath(_directory, index);
        if (!File.Exists(path))
        {
            if (_count >= MaxSegments)
                throw new JournalCapacityExceededException();

            _ = Interlocked.Increment(ref _count);
        }

        file.OpenSegment(path, true);
        if (file.Length != 0)
        {
            using var existing = new WalInput(path);
            _ = WalBlockScanner.ReadSegmentHeader(existing);
            if (existing.Length > WalBlockHeader.Segment.Length)
                throw new InvalidDataException("WAL target already contains data.");
        }

        file.Write(WalBlockHeader.Segment, 0);
        file.FlushToDisk();
        FileEx.FlushDirectoryEntry(path);
        if (!roll)
            return true;

        if (_precreated > 0)
        {
            _committed -= _precreated;
            _queue.ReclaimDisk(_precreated);
            _precreated = 0;
        }

        // Park via the writer's normal arm/recheck protocol. The batch stays sealed until the ledger responds.
        _pending = index;
        _ledger.EnqueueRoll(index, first, _published, _latch);
        return false;
    }

    private void UpdateCeiling()
    {
        // Each two successive rolls consume more than one segment in newly admitted blocks.
        // Each admission includes its own header, so even the first block of a roll is fully funded.
        var rolls = Convert.ToInt64(MaxSegments) - _count - (_missing ? 1 : 0) + (_precreated > 0 ? 1 : 0);
        var size = _queue.SegmentSize;
        var pairs = (rolls + 1) / 2;
        var room = rolls <= 0 ? Math.Max(0, size - _active) : Math.Min(pairs, long.MaxValue / size) * size;
        _queue.DiskCeiling = _committed + Math.Min(room, long.MaxValue - _committed);
    }

    private void Published()
    {
        Volatile.Write(ref _current, _pending);
        _queue.Notify();
    }
}
