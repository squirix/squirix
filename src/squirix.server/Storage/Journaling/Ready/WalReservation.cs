using System;
using System.IO;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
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
    private const int Durable = 5;

    private readonly WalReadyQueue _owner;
    private readonly WalReadyLane _lane;
    private readonly int _payloadBound;
    private readonly TaskCompletionSource<ulong> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _recordBound;
    private long _memory;
    private int _disk;
    private int _phase;
    private int _slot;
    private WalReplicaApply? _replica;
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

    internal int Lane => _lane.Index;

    internal Task? ApplyPredecessor { get; set; }

    internal long ReadyAt { get; private set; }

    internal ulong Dependency { get; private set; }

    internal bool IsTaken => Volatile.Read(ref _phase) == Taken;

    internal IJournalCoordinator? TraceSource { get; set; }

    internal IJournalOperationTraceScope? TraceScope { get; private set; }

    internal static long MemoryBound(int payload, int records)
    {
        // The prefix bucket can round up while a segmented entry retains its immutable tail.
        var entries = BitOperations.RoundUpToPowerOf2(uint.CreateChecked(Math.Max(16, records)));
        return (2L * payload) + (entries * Unsafe.SizeOf<EncodeContext>());
    }

    internal void PublishPut(CacheKey key, in JournalPutPayload entryBytes) =>
        PublishEffect(key, JournalOperationKind.Put, in entryBytes, null);

    internal void PublishPutWithEviction(
        CacheKey key, in JournalPutPayload entryBytes, string evictedKey) =>
        PublishEffect(key, JournalOperationKind.Put, in entryBytes, evictedKey);

    internal void PublishRemove(CacheKey key) =>
        PublishEffect(key, JournalOperationKind.Remove, default, null);

    internal void Abort()
    {
        Transition(Taken, Finished);
        _completion.SetCanceled(CancellationToken.None);
        _lane.Exit();
        _owner.ApplyWindow?.Abandon(_recordBound);
        _owner.Finish(_memory, _disk);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<TResult> ApplyAsync<TState, TResult>(
        TState state,
        Func<TState, CancellationToken, ValueTask<TResult>> apply)
    {
        if (_replica != null)
            return await _replica.ApplyAsync(state, apply).ConfigureAwait(false);

        // Ownership passes exactly once, after sync. Completion dispatches continuations away from the writer.
        var last = await Completion.ConfigureAwait(false);
        Transition(Durable, Finished);
        var window = _owner.ApplyWindow!;
        TResult result;
        try
        {
            if (ApplyPredecessor is { } previous)
                await previous.ConfigureAwait(false);

            if (_owner.Failure is { } failure)
                throw new InvalidOperationException("WAL has stopped after a failure.", failure);

            result = await apply(state, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _owner.Latch(error);
            window.Abandon(_recordBound);
            throw;
        }

        window.Applied(last, _recordBound);
        return result;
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
        if (!FinishWrite(createdSegment ? 0 : WalBlockHeader.Segment.Length))
            return;

        if (_replica == null && _owner.ApplyWindow is { } window)
        {
            Volatile.Write(ref _phase, Durable);
            window.Untrack(_slot);
            if (!_completion.TrySetResult(lastSequence))
            {
                // A timed-out caller has already released its key. Never apply this record out of order.
                Volatile.Write(ref _phase, Finished);
                window.Abandon(_recordBound);
            }

            return;
        }

        _replica?.Synced(lastSequence);
        _completion.SetResult(lastSequence);
    }

    internal void Fail(Exception error)
    {
        // Fail only after outstanding I/O has stopped referencing the block.
        ArgumentNullException.ThrowIfNull(error);
        Transition(Writing, Finished);
        _owner.Latch(error);
        if (FinishWrite(_disk))
            FailCompletion(error);
    }

    internal void MarkReplica()
    {
        if (!IsTaken || _recordBound != 1 || _owner.ApplyWindow == null)
            throw new InvalidOperationException("A replica requires one tracked WAL effect.");

        _replica = new WalReplicaApply(_owner);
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

            // A large segmented entry owns immutable, non-pooled bytes. The block keeps them
            // alive until Release, even if the caller stops waiting for durability.
            var largeTail = records.Length == 1 && records[0].PutPayload.Length > PreparedWalBlock.MaxGroupBytes &&
                records[0].PutPayload.Segmented is { ImmutableTail.Length: > PreparedWalBlock.MaxGroupBytes };
            var block = PreparedWalBlock.Prepare(records, _payloadBound, true, tailOwner != null || largeTail);
            _block = block;
            _owner.ApplyWindow?.Refund(_recordBound - records.Length);
            _recordBound = records.Length;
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
            _owner.ApplyWindow?.Abandon(_recordBound);
            Release(_disk);
            throw;
        }

        if (_replica == null && _owner.ApplyWindow is { } window)
            _slot = window.Track(_completion, ReadyAt);

        Volatile.Write(ref _phase, Published);
        _lane.Publish(this);
        _owner.ApplyWindow?.Signal();
        _owner.Notify();
    }

    internal void Select() => Transition(Published, Writing);

    private void FailCompletion(Exception error)
    {
        if (_replica == null)
        {
            _owner.ApplyWindow?.Untrack(_slot);
            _owner.ApplyWindow?.Abandon(_recordBound);
        }
        else
        {
            _replica.Synced(0);
        }

        _owner.Failures.FailWrite(_completion, error);
        if (_replica != null)
            _ = _completion.Task.Exception;
    }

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
            FailCompletion(error);
            return false;
        }
    }

    private void PublishEffect(CacheKey key, JournalOperationKind operation, in JournalPutPayload payload, string? victim)
    {
        if (_owner.Failure is { } failure)
            throw new InvalidOperationException("WAL failed before publication.", failure);

        var record = JournalRecord.RentForAppend();
        try
        {
            record.Key = key;
            record.Operation = operation;
            record.UnixMs = _owner.Clock.GetUtcNow().ToUnixTimeMilliseconds();
            record.PutPayload = payload;
            record.EvictedKey = victim;
            if (TraceSource is { AppendTracer: { } tracer } source)
            {
                JournalOperationTraceContext? context = new()
                {
                    ReplicaSync = _replica == null ? null : _completion.Task,
                    Namespace = string.IsNullOrEmpty(key.Namespace) ? null : key.Namespace,
                    PayloadBytes = operation == JournalOperationKind.Put ? payload.Length : null,
                    BlockBytes = WalReadyQueue.Envelope + BinaryJournalCodec.PrepareEncode(record).BodyLength,
                    GroupCommitEnabled = source.IsJournalGroupCommitEnabled,
                };
                TraceScope = tracer.Begin(operation, in context);
            }

            Publish([record]);
        }
        finally
        {
            record.ReturnToAppendPool();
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
