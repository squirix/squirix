using System;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Nonblocking WAL admission. The single writer owns selection and control of the drain.</summary>
internal sealed class WalReadyQueue : IJournalDurabilityCoordinator
{
    internal const int Envelope = WalBlockHeader.Size + WalBlockHeader.TrailerSize;
    private const int Cut = 1 << 29;
    private const int Stop = 1 << 30;
    private const int CountMask = Cut - 1;

    private readonly WalReadyLane[] _lanes;
    private readonly int _capacity;
    private readonly long _memoryLimit;
    private long _diskLimit;
    private long _memory;
    private long _disk;
    private int _attached;
    private WalWriterWake? _armed;
    private int _state;
    private int _cursor;

    internal WalReadyQueue(int lanes, int depth, long memoryLimit, long diskLimit, long segmentSize, TimeProvider clock, WalApplyWindow? applyWindow = null)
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
            _lanes[i] = new WalReadyLane(depth, i);

        _memoryLimit = memoryLimit;
        MaxDiskBytes = diskLimit;
        _diskLimit = diskLimit;
        SegmentSize = segmentSize;
        Clock = clock;
        ApplyWindow = applyWindow;
    }

    QuiescenceGate IJournalDurabilityCoordinator.InFlightApplyGate => ApplyWindow!.Gate;

    internal WalApplyWindow? ApplyWindow { get; }

    internal TimeProvider Clock { get; }

    internal bool Closing => Volatile.Read(ref _state) >= Cut;

    internal long DiskCeiling
    {
        get => Volatile.Read(ref _diskLimit);
        set => Volatile.Write(ref _diskLimit, Math.Min(value, MaxDiskBytes));
    }

    internal long MaxDiskBytes { get; }

    internal long SegmentSize { get; }

    internal long DiskBytes => Volatile.Read(ref _disk);

    internal bool Drained => Outstanding == 0;

    internal Exception? Failure => Failures.Error;

    internal FailureLatch Failures { get; } = new();

    internal long MemoryBytes => Volatile.Read(ref _memory);

    internal int Outstanding => Volatile.Read(ref _state) & CountMask;

    internal JournalStallProbe? StallProbe { get; init; }

    internal bool Stopped => (Volatile.Read(ref _state) & Stop) != 0;

    async ValueTask IJournalDurabilityCoordinator.AwaitDurabilityCommitAsync(CancellationToken cancellationToken)
    {
        using var pause = await ApplyWindow!.PauseAsync(cancellationToken).ConfigureAwait(false);
        if (Failure is { } error)
            throw new InvalidOperationException("WAL durability failed.", error);
    }

    void IJournalDurabilityCoordinator.FailJournalPipeline(Exception reason) => Latch(reason);

    internal void Arm(WalWriterWake? wake) => Interlocked.Exchange(ref _armed, wake);

    internal void Attach()
    {
        if (Interlocked.Exchange(ref _attached, 1) != 0)
            throw new InvalidOperationException("WAL queue already has a writer.");
    }

    internal void RestoreDisk(long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        if (Outstanding != 0 || Interlocked.CompareExchange(ref _disk, bytes, 0) != 0)
            throw new InvalidOperationException("Cannot restore WAL usage after admission.");
    }

    internal void ReclaimDisk(long bytes)
    {
        if (bytes > DiskBytes)
            throw new InvalidDataException("WAL retention exceeds charged bytes.");

        _ = Interlocked.Add(ref _disk, -bytes);
        ApplyWindow?.Signal();
    }

    internal void BeginCut()
    {
        _ = Interlocked.Or(ref _state, Cut);
        Notify();
    }

    internal void Close()
    {
        _ = Interlocked.Or(ref _state, Stop);
        ApplyWindow?.Signal();
        Notify();
    }

    internal void Notify() => Interlocked.Exchange(ref _armed, null)?.Signal();

    internal bool HasBlocked(ulong through)
    {
        foreach (var lane in _lanes)
        {
            if (lane.Blocked(through))
                return true;
        }

        return false;
    }

    internal void Latch(Exception error)
    {
        Failures.Record(error);
        Close();
    }

    internal bool TryReopen()
    {
        if (Interlocked.CompareExchange(ref _state, 0, Cut) != Cut)
            return false;

        ApplyWindow?.Signal();
        return true;
    }

    internal async ValueTask<WalReservation> TakeAsync(int lane, int bound, CancellationToken token)
    {
        var window = ApplyWindow ?? ThrowHelper.Throw<WalApplyWindow>(new InvalidOperationException("Apply tracking is required."));
        var bytes = bound + Envelope + WalBlockHeader.Segment.Length;
        ValidateSize(bytes);

        while (true)
        {
            if (TryTake(lane, bound, 1, token, out var item))
                return item;

            // Register before rechecking to cover a release racing the first attempt.
            var signal = window.Register();
            if (Stopped)
                throw new InvalidOperationException("WAL admission stopped.", Failure ?? new ObjectDisposedException(nameof(WalReadyQueue)));
            if (DiskBytes > MaxDiskBytes - bytes)
                throw new JournalCapacityExceededException();
            if (Drained && DiskBytes > DiskCeiling - bytes)
                throw new JournalCapacityExceededException("WAL request exceeds the configured segment count.");
            if (TryTake(lane, bound, 1, token, out item))
                return item;

            try
            {
                await signal.Task.WaitAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                StallProbe?.ReportWaitCanceled("WAL admission");
                throw;
            }
        }
    }

    internal bool TrySelect(ulong through, [NotNullWhen(true)] out WalReservation? selected, long readyThrough = long.MaxValue)
    {
        var failure = Failure;
        for (var i = 0; i < _lanes.Length; i++)
        {
            var lane = _lanes[_cursor];
            _cursor = (_cursor + 1) % _lanes.Length;
            if (!lane.TryRead(failure == null ? through : ulong.MaxValue, failure == null ? readyThrough : long.MaxValue, out selected))
                continue;

            ApplyWindow?.Signal();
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
        ValidateBounds(payloadBound, recordBound);

        // Include a potential segment roll before admitting the producer.
        var disk = payloadBound + Envelope + WalBlockHeader.Segment.Length;
        var memory = WalReservation.MemoryBound(payloadBound, recordBound);
        if (disk > SegmentSize || memory > _memoryLimit || disk > MaxDiskBytes)
            throw new InvalidOperationException("WAL request exceeds configured capacity.");

        if (Volatile.Read(ref _state) >= _capacity || !lane.TryEnter())
            return false;

        WalReservation candidate;
        var admitted = false;
        try
        {
            if (!TryFund(memory, disk))
                return false;

            try
            {
                candidate = new WalReservation(this, lane, payloadBound, recordBound, memory, disk);
                if (ApplyWindow?.TryReserve(recordBound) == false)
                {
                    Refund(memory, disk);
                    return false;
                }
            }
            catch
            {
                Refund(memory, disk);
                throw;
            }

            admitted = Admit(token);
            if (!admitted)
            {
                ApplyWindow?.Abandon(recordBound);
                Refund(memory, disk);
                token.ThrowIfCancellationRequested();
                return false;
            }
        }
        finally
        {
            if (!admitted)
            {
                lane.Exit();
                if (token.IsCancellationRequested)
                    ApplyWindow?.Signal();
            }
        }

        reservation = candidate;
        return true;
    }

    internal void Finish(long memory, int disk)
    {
        Refund(memory, disk);
        _ = Interlocked.Decrement(ref _state);
        ApplyWindow?.Signal();
        if (Closing)
            Notify();
    }

    internal void Refund(long memory, int disk)
    {
        _ = Interlocked.Add(ref _memory, -memory);
        _ = Interlocked.Add(ref _disk, -disk);
    }

    private static void ValidateBounds(int payloadBound, int recordBound)
    {
        if (recordBound is < 1 or > PreparedWalBlock.MaxRecords)
            throw new ArgumentOutOfRangeException(nameof(recordBound));

        if (payloadBound < BinaryJournalCodec.FixedPrefixSize || payloadBound > JournalSegmentLimits.MaxFramePayloadBytes)
            throw new ArgumentOutOfRangeException(nameof(payloadBound));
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

    private bool TryFund(long memory, int disk)
    {
        if (!Claim(ref _memory, memory, _memoryLimit))
            return false;

        if (Claim(ref _disk, disk, DiskCeiling))
        {
            if (DiskBytes <= DiskCeiling)
                return true;

            _ = Interlocked.Add(ref _disk, -disk);
        }

        _ = Interlocked.Add(ref _memory, -memory);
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

    private void ValidateSize(int bytes)
    {
        if (bytes > SegmentSize)
            throw new JournalCapacityExceededException("WAL request exceeds the configured segment size.");
        if (bytes > MaxDiskBytes)
            throw new JournalCapacityExceededException();
    }

    internal sealed class FailureLatch
    {
        private Exception? _error;
        private Task<ulong>? _firstFault;

        internal Exception? Error => Volatile.Read(ref _error);

        internal void Record(Exception error) => _ = Interlocked.CompareExchange(ref _error, error, null);

        internal void FailWrite(TaskCompletionSource<ulong> completion, Exception error)
        {
            // Only the writer drains reservations. Reuse the first fault's dispatch state so later
            // completions do not capture stack frames added by callers rethrowing the same exception.
            if (!ReferenceEquals(error, Error))
                _ = completion.TrySetException(error);
            else if (_firstFault != null)
                _ = completion.TrySetFromTask(_firstFault);
            else if (completion.TrySetException(error))
                _firstFault = completion.Task;
        }
    }
}
