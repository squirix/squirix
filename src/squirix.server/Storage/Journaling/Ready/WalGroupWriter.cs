using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Storage.Journaling.Codec;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Single owner of a fresh WAL suffix, starting immediately after the verified recovery prefix.</summary>
[SuppressMessage("Performance", "MA0182", Justification = "Isolated WAL engine verified before executor activation.")]
internal sealed class WalGroupWriter : IDisposable
{
    private readonly WalReadyQueue _queue;
    private readonly IJournalSegmentWriter _file;
    private readonly Func<ulong, string> _path;
    private readonly WalFlushWindow _window;
    private readonly List<WalReservation> _batch = [];
    private readonly byte[] _staging;
    private WalReservation? _next;
    private long _start;
    private long _used;
    private long _oldest;
    private int _bytes;
    private int _records;
    private int _running;
    private ulong _written;
    private ulong _durable;

    internal WalGroupWriter(WalReadyQueue queue, IJournalSegmentWriter file, Func<ulong, string> path, WalFlushWindow window, ulong recovered = 0)
    {
        queue.Attach();
        _queue = queue;
        _file = file;
        _path = path;
        _window = window;
        _written = recovered;
        _durable = recovered;
        _staging = GC.AllocateUninitializedArray<byte>(window.MaxBytes);
    }

    internal ulong DurableThrough => Volatile.Read(ref _durable);

    internal ulong WrittenThrough => Volatile.Read(ref _written);

    public void Dispose()
    {
        if (Volatile.Read(ref _running) == 2)
            return;

        _queue.Close();
        Run();
    }

    internal void Run()
    {
        if (Interlocked.CompareExchange(ref _running, 1, 0) != 0)
            throw new InvalidOperationException("A WAL already has a writer.");

        try
        {
            while (!_queue.Stopped || !_queue.Drained)
            {
                var delay = Pump();
                if (delay == TimeSpan.Zero)
                    continue;

                // Arm before the final scan. A racing publication either appears in it or cancels parking.
                _queue.Arm();
                delay = Pump();
                if (delay != TimeSpan.Zero && !(_queue.Stopped && _queue.Drained))
                    _queue.Wait(delay);
            }
        }
        finally
        {
            try
            {
                _file.Dispose();
            }
            catch (Exception error)
            {
                _queue.Latch(error);
            }
            finally
            {
                Volatile.Write(ref _running, 2);
            }
        }
    }

    internal TimeSpan Step()
    {
        if (Interlocked.CompareExchange(ref _running, 1, 0) != 0)
            throw new InvalidOperationException("The WAL writer is busy or closed.");

        try
        {
            return Pump();
        }
        finally
        {
            Volatile.Write(ref _running, 0);
        }
    }

    private TimeSpan Pump()
    {
        try
        {
            return Collect();
        }
        catch (Exception error)
        {
            _queue.Latch(error);
            FailPending(error);
            return TimeSpan.Zero;
        }
    }

    private TimeSpan Collect()
    {
        if (_queue.Failure is { } failure)
        {
            FailPending(failure);
            _ = _queue.TrySelect(0, out _);
            return Timeout.InfiniteTimeSpan;
        }

        while (true)
        {
            if (_batch.Count != 0 && Due())
                return Commit();

            if (_next == null && !_queue.TrySelect(_durable, out _next))
                return OnIdle();

            if (!Stage(_next))
                return Commit();

            _next = null;
        }
    }

    private TimeSpan Commit()
    {
        var first = checked(_written + 1);
        var created = _used == 0 || _batch[0].Block.RequiresRoll(_used, _queue.SegmentSize);
        if (created)
            Open(first);

        if (_bytes > _window.MaxBytes)
            _batch[0].Block.WriteLarge(_file, _used, first);
        else
            WriteBatch(first);

        _used += _bytes;
        Volatile.Write(ref _written, _written + Convert.ToUInt64(_records));
        _file.FlushToDisk();
        Volatile.Write(ref _durable, _written);
        _window.Observe(_records);
        Acknowledge(first, created);
        return TimeSpan.Zero;
    }

    private void Acknowledge(ulong first, bool created)
    {
        var last = first - 1;
        for (var i = 0; i < _batch.Count; i++)
        {
            var item = _batch[i];
            last += Convert.ToUInt64(item.Block.Count);
            item.Complete(last, created && i == 0);
        }

        Clear();
    }

    private void Clear()
    {
        _batch.Clear();
        _records = 0;
        _bytes = 0;
    }

    private bool Due() =>
        _records >= _window.MaxRecords || _bytes >= _window.MaxBytes ||
        (_window.Delay > TimeSpan.Zero && Remaining() <= TimeSpan.Zero);

    private void FailPending(Exception error)
    {
        foreach (var item in CollectionsMarshal.AsSpan(_batch))
            item.Fail(error);
        Clear();
        _next?.Fail(error);
        _next = null;
    }

    private TimeSpan OnIdle()
    {
        if (_batch.Count == 0)
        {
            return _queue.Closing && !_queue.Drained && _queue.HasBlocked(_durable)
                ? throw new InvalidDataException("Unsatisfied WAL dependency at drain.")
                : Timeout.InfiniteTimeSpan;
        }

        var remaining = Remaining();
        return _queue.Closing || remaining <= TimeSpan.Zero ? Commit() : remaining;
    }

    private void Open(ulong first)
    {
        _file.OpenSegment(_path(first), true);
        if (_file.Length != 0)
            throw new InvalidDataException("WAL segment already contains data.");

        _file.Write(WalBlockHeader.Segment, 0);
        _used = WalBlockHeader.Segment.Length;
    }

    private TimeSpan Remaining() => _window.Delay - _queue.Clock.GetElapsedTime(_oldest);

    private bool Stage(WalReservation item)
    {
        var block = item.Block;
        if (_batch.Count == 0)
        {
            _start = _used == 0 || block.RequiresRoll(_used, _queue.SegmentSize) ? WalBlockHeader.Segment.Length : _used;
            _oldest = item.ReadyAt;
        }
        else if (block.TotalLength > _window.MaxBytes - _bytes || block.Count > _window.MaxRecords - _records ||
                 block.TotalLength > _queue.SegmentSize - _start - _bytes)
        {
            return false;
        }

        _oldest = Math.Min(_oldest, item.ReadyAt);
        _bytes += block.TotalLength;
        _records += block.Count;
        _batch.Add(item);
        return true;
    }

    private void WriteBatch(ulong sequence)
    {
        var offset = 0;
        foreach (var item in CollectionsMarshal.AsSpan(_batch))
        {
            var block = item.Block;
            block.CopyTo(_staging.AsSpan(offset), sequence);
            offset += block.TotalLength;
            sequence += Convert.ToUInt64(block.Count);
        }

        _file.Write(_staging.AsSpan(0, _bytes), _used);
    }
}
