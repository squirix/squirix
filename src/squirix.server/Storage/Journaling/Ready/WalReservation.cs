using System;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Each take creates a distinct generation. Ring reuse never revives a stale producer or writer.</summary>
internal sealed class WalReservation
{
    private const int Taken = 0;
    private const int Encoding = 1;
    private const int Published = 2;
    private const int Writing = 3;
    private const int Finished = 4;

    private readonly WalReadyQueue _owner;
    private readonly WalReadyLane _lane;
    private readonly int _payloadBound;
    private readonly int _recordBound;
    private readonly TaskCompletionSource<ulong> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _memory;
    private int _disk;
    private int _phase;
    private PreparedWalBlock? _block;
    private IDisposable? _tailOwner;

    internal WalReservation(WalReadyQueue owner, WalReadyLane lane, int payloadBound, int recordBound, long memory, int disk)
    {
        _owner = owner;
        _lane = lane;
        _payloadBound = payloadBound;
        _recordBound = recordBound;
        _memory = memory;
        _disk = disk;
    }

    internal PreparedWalBlock Block => Volatile.Read(ref _phase) == Writing
        ? _block!
        : throw new InvalidOperationException("The writer does not own this WAL block.");

    internal ValueTask<ulong> Completion => new(_completion.Task);

    internal long ReadyAt { get; private set; }

    internal ulong Dependency { get; private set; }

    internal static long MemoryBound(int payload, int records)
    {
        // The prefix bucket can round up while a segmented entry retains its immutable tail.
        var entries = BitOperations.RoundUpToPowerOf2(uint.CreateChecked(Math.Max(16, records)));
        return (2L * payload) + (entries * Unsafe.SizeOf<EncodeContext>());
    }

    internal void Abort()
    {
        Transition(Taken, Finished);
        _completion.SetCanceled(CancellationToken.None);
        _lane.Exit();
        _owner.Finish(_memory, _disk);
    }

    internal void Complete(ulong lastSequence, bool createdSegment)
    {
        // Called after sync. Charge the actual segment header only on creation or roll.
        if (_owner.Failure is { } error)
        {
            Fail(error);
            return;
        }

        Transition(Writing, Finished);
        if (FinishWrite(createdSegment ? 0 : WalBlockHeader.Segment.Length))
            _completion.SetResult(lastSequence);
    }

    internal void Fail(Exception error)
    {
        // Fail only after outstanding I/O has stopped referencing the block.
        ArgumentNullException.ThrowIfNull(error);
        Transition(Writing, Finished);
        _owner.Latch(error);
        if (FinishWrite(_disk))
            _completion.SetException(error);
    }

    internal void Publish(ReadOnlySpan<JournalRecord> records, ulong dependency = 0, IDisposable? tailOwner = null)
    {
        // Consumes the optional immutable tail lease once encoding starts, including on failure.
        Transition(Taken, Encoding);
        _tailOwner = tailOwner;
        try
        {
            if (records.Length > _recordBound)
                throw new InvalidDataException("WAL group exceeds reserved count.");

            var block = PreparedWalBlock.Prepare(records, _payloadBound, true, tailOwner != null);
            _block = block;
            var disk = block.TotalLength + WalBlockHeader.Segment.Length;
            _owner.Refund(_memory - block.RetainedBytes, _disk - disk);
            _memory = block.RetainedBytes;
            _disk = disk;
            Dependency = dependency;
            ReadyAt = _owner.Clock.GetTimestamp();
        }
        catch
        {
            _completion.SetCanceled(CancellationToken.None);
            Volatile.Write(ref _phase, Finished);
            _lane.Exit();
            Release(_disk);
            throw;
        }

        Volatile.Write(ref _phase, Published);
        _lane.Publish(this);
        _owner.Notify();
    }

    internal void Select() => Transition(Published, Writing);

    private bool FinishWrite(int disk)
    {
        try
        {
            Release(disk);
            return true;
        }
        catch (Exception error)
        {
            _owner.Latch(error);
            _completion.SetException(error);
            return false;
        }
    }

    private void Release(int disk)
    {
        try
        {
            _block?.Release();
            _block = null;
            _tailOwner?.Dispose();
            _tailOwner = null;
        }
        finally
        {
            _owner.Finish(_memory, disk);
        }
    }

    private void Transition(int expected, int next)
    {
        if (Interlocked.CompareExchange(ref _phase, next, expected) != expected)
            throw new InvalidOperationException("Stale or invalid WAL ownership transition.");
    }
}
