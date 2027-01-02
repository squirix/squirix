using System;
using System.Collections.Generic;
using System.IO;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Single owner of WAL writes and rotation after the verified recovery prefix.</summary>
internal sealed class WalGroupWriter : IDisposable
{
    private readonly WalReadyQueue _queue;
    private readonly IJournalSegmentWriter _file;
    private readonly Func<ulong, string>? _path;
    private readonly WalSegmentStore? _store;
    private readonly WalFlushWindow _window;
    private readonly List<WalReservation> _batch = [];
    private byte[] _staging = [];
    private WalReservation? _next;
    private long _used;
    private long _oldest;
    private int _bytes;
    private int _records;
    private int _running;
    private ulong _written;
    private ulong _durable;

    internal WalGroupWriter(WalReadyQueue queue, IJournalSegmentWriter file, Func<ulong, string>? path, WalFlushWindow window, ulong recovered = 0, WalSegmentStore? store = null)
    {
        if (queue.ApplyWindow is { } apply && apply.Through != recovered)
            throw new ArgumentException("WAL recovery and apply prefixes differ.", nameof(recovered));

        if ((path == null) == (store == null) || (store != null && store.Recovery.NextSequence - 1 != recovered))
            throw new ArgumentException("Expected one matching WAL segment source.", nameof(store));

        queue.Attach();
        _store = store;
        store?.Attach(file);
        _used = store?.Recovery.Used ?? 0;
        _queue = queue;
        _file = file;
        _path = path;
        _window = window;
        _written = recovered;
        _durable = recovered;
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

    internal async ValueTask<TResult> CaptureAsync<TState, TResult>(
        TState state,
        Func<TState, ulong, CancellationToken, ValueTask<TResult>> capture,
        CancellationToken cancellationToken)
    {
        var window = ThrowHelper.Required(_queue.ApplyWindow, "WAL apply tracking is required.");
        using var pause = await window.PauseAsync(cancellationToken).ConfigureAwait(false);
        return _queue.Failure != null || _queue.Stopped || window.Through != DurableThrough
            ? throw new InvalidOperationException("Cannot capture an incomplete WAL prefix.", _queue.Failure)
            : await capture(state, window.Through, cancellationToken).ConfigureAwait(false);
    }

    internal void Run()
    {
        if (Interlocked.CompareExchange(ref _running, 1, 0) != 0)
            throw new InvalidOperationException("A WAL already has a writer.");

        try
        {
            using var wake = new WalWriterWake();
            while (!_queue.Stopped || !_queue.Drained)
            {
                var delay = Pump();
                if (delay == TimeSpan.Zero)
                    continue;

                // Arm before the final scan. A racing publication either appears in it or cancels parking.
                _queue.Arm(wake);
                delay = Pump();
                if (delay != TimeSpan.Zero && !(_queue.Stopped && _queue.Drained))
                    wake.Wait(delay);
                _queue.Arm(null);
            }
        }
        finally
        {
            try
            {
                _queue.Arm(null);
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
            _store?.Reclaim();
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

        if (_store is { Publishing: true })
            return Commit();

        // If I/O outlasted the next group's window, seal one bounded slice of the
        // existing backlog without parking or admitting arrivals after this scan.
        long? backlog = null;
        while (true)
        {
            if (_batch.Count != 0 && Due(backlog != null))
                return Commit();

            if (_next == null && !_queue.TrySelect(_durable, out _next, backlog ?? long.MaxValue))
                return OnIdle();

            if (!Stage(_next))
                return Commit();

            _next = null;
            if (_batch.Count == 1)
                backlog = BacklogCutoff();
        }
    }

    private long? BacklogCutoff()
    {
        if (_window.Delay == TimeSpan.Zero)
            return null;

        var now = _queue.Clock.GetTimestamp();
        return _queue.Clock.GetElapsedTime(_oldest, now) >= _window.Delay ? now : null;
    }

    private TimeSpan Commit()
    {
        // Grow before opening a segment. Skip intermediate multi-megabyte allocations on the way to a full window.
        if (_bytes > _staging.Length && _bytes <= _window.MaxBytes)
        {
            const int smallBatchLimit = 256 * 1024;
            var capacity = _bytes <= smallBatchLimit
                ? Math.Min(_window.MaxBytes, int.CreateChecked(BitOperations.RoundUpToPowerOf2(uint.CreateChecked(_bytes))))
                : _window.MaxBytes;
            _staging = GC.AllocateUninitializedArray<byte>(capacity);
        }

        var first = checked(_written + 1);
        var created = _used == 0 || _batch[0].Block.RequiresRoll(_used, _queue.SegmentSize);
        if (created && !TryOpen(first))
            return Timeout.InfiniteTimeSpan;

        if (_bytes > _window.MaxBytes)
            _batch[0].Block.WriteLarge(_file, _used, first);
        else
            WriteBatch(first);

        _used += _bytes;
        Volatile.Write(ref _written, _written + Convert.ToUInt64(_records));
        _file.FlushToDisk();
        Volatile.Write(ref _durable, _written);
        _window.Observe(_records);
        _store?.RecordCommit(_records, _bytes, _used, created, _queue.Clock.GetElapsedTime(_oldest).TotalMilliseconds);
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

    private bool Due(bool draining) =>
        _records >= _window.MaxRecords || _bytes >= _window.MaxBytes ||
        (!draining && _window.Delay > TimeSpan.Zero && Remaining() <= TimeSpan.Zero);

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

    private bool TryOpen(ulong first)
    {
        if (_store != null)
        {
            if (!_store.TryOpen(_file, first, _used != 0))
                return false;

            _used = WalBlockHeader.Segment.Length;
            return true;
        }

        _file.OpenSegment(_path!(first), true);
        if (_file.Length != 0)
            throw new InvalidDataException("WAL segment already contains data.");

        _file.Write(WalBlockHeader.Segment, 0);
        _used = WalBlockHeader.Segment.Length;
        return true;
    }

    private TimeSpan Remaining() => _window.Delay - _queue.Clock.GetElapsedTime(_oldest);

    private long BatchStart() => _used == 0 || _batch[0].Block.RequiresRoll(_used, _queue.SegmentSize) ? WalBlockHeader.Segment.Length : _used;

    private bool Stage(WalReservation item)
    {
        var block = item.Block;
        if (_batch.Count == 0)
            _oldest = item.ReadyAt;
        else if (block.TotalLength > _window.MaxBytes - _bytes || block.Count > _window.MaxRecords - _records ||
                 block.TotalLength > _queue.SegmentSize - BatchStart() - _bytes)
            return false;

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
