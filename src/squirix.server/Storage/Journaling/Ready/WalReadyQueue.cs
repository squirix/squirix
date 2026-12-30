using System;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using Squirix.Server.Storage.Journaling.Codec;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Nonblocking WAL admission. The single writer owns selection and control of the drain.</summary>
[SuppressMessage("Performance", "MA0182", Justification = "Isolated WAL path exercised before executor activation.")]
internal sealed class WalReadyQueue
{
    internal const int Envelope = WalBlockHeader.Size + WalBlockHeader.TrailerSize;
    private const int Cut = 1 << 29;
    private const int Stop = 1 << 30;
    private const int CountMask = Cut - 1;

    private readonly WalReadyLane[] _lanes;
    private readonly int _capacity;
    private readonly long _memoryLimit;
    private readonly long _diskLimit;
    private readonly long _segmentSize;
    private long _memory;
    private long _disk;
    private int _state;
    private int _cursor;
    private Exception? _failure;

    internal WalReadyQueue(int lanes, int depth, long memoryLimit, long diskLimit, long segmentSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(lanes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(depth);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(memoryLimit);
        ArgumentOutOfRangeException.ThrowIfNegative(diskLimit);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(segmentSize);
        _capacity = checked(lanes * depth);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(depth, CountMask / lanes);
        _lanes = new WalReadyLane[lanes];
        for (var i = 0; i < lanes; i++)
            _lanes[i] = new WalReadyLane(depth);

        _memoryLimit = memoryLimit;
        _diskLimit = diskLimit;
        _segmentSize = segmentSize;
    }

    internal long DiskBytes => Volatile.Read(ref _disk);

    internal bool Drained => Outstanding == 0;

    internal Exception? Failure => Volatile.Read(ref _failure);

    internal long MemoryBytes => Volatile.Read(ref _memory);

    internal int Outstanding => Volatile.Read(ref _state) & CountMask;

    internal bool Stopped => (Volatile.Read(ref _state) & Stop) != 0;

    internal void BeginCut() => Interlocked.Or(ref _state, Cut);

    internal void Close() => Interlocked.Or(ref _state, Stop);

    internal void Latch(Exception error)
    {
        Close();
        _ = Interlocked.CompareExchange(ref _failure, error, null);
    }

    internal bool TryReopen() => Interlocked.CompareExchange(ref _state, 0, Cut) == Cut;

    internal bool TrySelect(ulong through, [NotNullWhen(true)] out WalReservation? selected)
    {
        var failure = Failure;
        for (var i = 0; i < _lanes.Length; i++)
        {
            var lane = _lanes[_cursor];
            _cursor = (_cursor + 1) % _lanes.Length;
            if (!lane.TryRead(failure == null ? through : ulong.MaxValue, out selected))
                continue;

            if (failure == null)
                return true;

            // The writer keeps polling until drained, including producers still encoding at failure.
            selected.Fail(failure);
        }

        selected = null;
        return false;
    }

    internal bool TryTake(int laneIndex, int payloadBound, int recordBound, CancellationToken token, [NotNullWhen(true)] out WalReservation? reservation)
    {
        reservation = null;
        token.ThrowIfCancellationRequested();
        var lane = _lanes[laneIndex];
        if (recordBound is < 1 or > PreparedWalBlock.MaxRecords)
            throw new ArgumentOutOfRangeException(nameof(recordBound));

        if (payloadBound < BinaryJournalCodec.FixedPrefixSize || payloadBound > JournalSegmentLimits.MaxFramePayloadBytes)
            throw new ArgumentOutOfRangeException(nameof(payloadBound));

        // Include a potential segment roll before admitting the producer.
        var disk = payloadBound + Envelope + WalBlockHeader.Segment.Length;
        var memory = WalReservation.MemoryBound(payloadBound, recordBound);
        if (disk > _segmentSize || memory > _memoryLimit || disk > _diskLimit)
            throw new InvalidOperationException("WAL request exceeds configured capacity.");

        if (Volatile.Read(ref _state) >= _capacity || !lane.TryEnter())
            return false;

        try
        {
            if (!Claim(ref _memory, memory, _memoryLimit))
                return false;

            if (!Claim(ref _disk, disk, _diskLimit))
            {
                _ = Interlocked.Add(ref _memory, -memory);
                return false;
            }

            WalReservation candidate;
            try
            {
                candidate = new WalReservation(this, lane, payloadBound, recordBound, memory, disk);
            }
            catch
            {
                Refund(memory, disk);
                throw;
            }

            if (!Admit(token))
            {
                Refund(memory, disk);
                token.ThrowIfCancellationRequested();
                return false;
            }

            reservation = candidate;
            return true;
        }
        finally
        {
            if (reservation == null)
                lane.Exit();
        }
    }

    internal void Finish(long memory, int disk)
    {
        Refund(memory, disk);
        _ = Interlocked.Decrement(ref _state);
    }

    internal void Refund(long memory, int disk)
    {
        _ = Interlocked.Add(ref _memory, -memory);
        _ = Interlocked.Add(ref _disk, -disk);
    }

    private static bool Claim(ref long used, long amount, long limit)
    {
        var current = Volatile.Read(ref used);
        while (amount <= limit - current)
        {
            var observed = Interlocked.CompareExchange(ref used, current + amount, current);
            if (observed == current)
                return true;

            current = observed;
        }

        return false;
    }

    private bool Admit(CancellationToken token)
    {
        var current = Volatile.Read(ref _state);
        while (current < _capacity && !token.IsCancellationRequested)
        {
            var observed = Interlocked.CompareExchange(ref _state, current + 1, current);
            if (observed == current)
                return true;

            current = observed;
        }

        return false;
    }
}
