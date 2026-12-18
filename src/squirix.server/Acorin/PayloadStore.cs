using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Utils;

namespace Squirix.Server.Acorin;

/// <summary>Stores cache values while the node owns entry metadata and expiry.</summary>
internal sealed class PayloadStore : IDisposable
{
    private const long ResidentBudget = 128L << 20;
    private const long DefaultBackingWriteBudget = 1L << 30;
    private const long BackingAppendHeadroom = 128L << 20;
    private const long AppendMetadataAllowance = 64;
    private const int SnapshotSlots = 1024;
    private const int MaximumSnapshotBytes = 512;
    private const int RetirementBatchSize = 16;
    private const int RetryDelayMilliseconds = 1000;
    private const string BackingWriteRefused = "The Acorin backing store has no space available for this write.";

    private readonly ScratchDirectory? _scratch;
    private readonly long _backingWriteBudget;
    private readonly IServerLogger _logger;
    private IDisposable? _keyedIndex;
    private Snapshot[]? _snapshots;
    private Queue<long>? _pendingRetirements;
    private long _retryRetirementAt;
    private long _retryBackingAt;
    private long _nextRecord;

    private PayloadStore(ScratchDirectory? scratch, long backingWriteBudget, bool allowResidentFallback, IServerLogger logger)
    {
        _scratch = scratch;
        _backingWriteBudget = backingWriteBudget;
        _logger = logger;
        AllowsResidentFallback = allowResidentFallback;
        if (scratch == null)
            return;
        BackingStore = MemoryStore.CreateScratch(logger, Path.Join(scratch.Path, "payloads"), 8192, ResidentBudget, 1024, backingWriteBudget);
        Compaction = new BackingCompaction(BackingStore, backingWriteBudget, logger);
    }

    internal MemoryStore? BackingStore { get; }

    internal BackingCompaction? Compaction { get; }

    internal bool AllowsResidentFallback { get; }

    public void Dispose()
    {
        try
        {
            try
            {
                _keyedIndex?.Dispose();
            }
            finally
            {
                Compaction?.Stop();
            }
        }
        finally
        {
            try
            {
                BackingStore?.Dispose();
            }
            finally
            {
                _scratch?.Dispose();
            }
        }
    }

    internal static PayloadStore Create(IServerLogger logger, long backingWriteBudget = DefaultBackingWriteBudget, bool allowResidentFallback = false, string? scratchRoot = null)
    {
        try
        {
            return CreateWithScratch(logger, backingWriteBudget, allowResidentFallback, scratchRoot ?? Path.GetTempPath());
        }
        catch (Exception error) when (allowResidentFallback && ScratchCapacityException.IsUnavailable(error))
        {
            EngineLog.ScratchUnavailableAtStartup(logger, error);
            return new PayloadStore(null, backingWriteBudget, true, logger);
        }
    }

    internal void AttachKeyedIndex(IDisposable index)
    {
        if (Interlocked.CompareExchange(ref _keyedIndex, index, null) != null)
            throw new InvalidOperationException("Acorin payload storage already owns a keyed index.");
    }

    internal StoredValue Write(StoredValue value, StoredValue previous, bool recovering = false)
    {
        if (BackingStore == null)
            return value;
        RetryRetirements();
        if (_pendingRetirements is { Count: > 0 })
        {
            Compaction?.RequestForRetirement();
            return RefuseBacking(value, recovering);
        }

        if (_retryBackingAt != 0 && Environment.TickCount64 < _retryBackingAt)
            return RefuseBacking(value, recovering);

        try
        {
            return HasBackingSpace(Math.Max(sizeof(long), value.Memory.Length), sizeof(long), out _) ? WriteRecord(value, previous) : RefuseBacking(value, recovering);
        }
        catch (ScratchCapacityException error)
        {
            if (!error.SegmentUnavailable)
                _retryBackingAt = Environment.TickCount64 + RetryDelayMilliseconds;

            return RefuseBacking(value, recovering);
        }
    }

    internal StoredValue Read(StoredValue value)
    {
        Span<byte> key = stackalloc byte[sizeof(long)];
        BinaryPrimitives.WriteInt64LittleEndian(key, value.ReferenceValue);
        var kind = value.ReferenceKind;
        if (kind <= StoredValueKind.Double)
            return ReadScalar(key, kind);

        var record = value.ReferenceValue;
        var index = SnapshotIndex(record);
        if (_snapshots?[index] is { } snapshot && snapshot.Record == record)
            return snapshot.Value;

        var result = ReadBytes(key, kind);
        if (kind is not (StoredValueKind.Text or StoredValueKind.Json) || result.Memory.Length > MaximumSnapshotBytes)
            return result;

        // Callers hold the cache lock. Published bytes are never edited or returned to a pool.
        var snapshots = _snapshots ??= new Snapshot[SnapshotSlots];
        snapshots[index] = new Snapshot(record, result);

        return result;
    }

    internal void Remove(StoredValue value)
    {
        var record = value.ReferenceValue;
        InvalidateSnapshot(record);
        RetryRetirements();
        if (_pendingRetirements is not { Count: > 0 } && TryRetire(record))
            return;
        (_pendingRetirements ??= new Queue<long>()).Enqueue(record);
    }

    internal ArraySegment<byte> ReadKeyed(ReadOnlySpan<byte> key, ulong? hash = null, ValueReadBuffer? destination = null) =>
        BackingStore == null ? default : MemoryStore.OwnedRecords.Read(BackingStore, key, 0, hash, destination);

    internal bool TryReadKeyedHeader(ReadOnlySpan<byte> key, Span<byte> destination, ulong? hash = null) =>
        BackingStore != null && MemoryStore.OwnedRecords.TryReadPrefix(BackingStore, key, destination, hash);

    internal bool TryWriteKeyed(ReadOnlySpan<byte> key, ReadOnlySpan<byte> header, ReadOnlySpan<byte> value, bool recovering, ulong? hash = null)
    {
        if (BackingStore == null)
            return false;

        long? quotaLimit = null;
        try
        {
            var retryAt = Volatile.Read(ref _retryBackingAt);
            if ((retryAt == 0 || Environment.TickCount64 >= retryAt) && HasBackingSpace(checked(header.Length + value.Length), key.Length, out quotaLimit))
            {
                MemoryStore.OwnedRecords.Set(BackingStore, key, header, value, hash);
                return true;
            }
        }
        catch (ScratchCapacityException error) when (!error.QuotaExhausted)
        {
            quotaLimit = null;
            if (!error.SegmentUnavailable)
                Volatile.Write(ref _retryBackingAt, Environment.TickCount64 + RetryDelayMilliseconds);
        }
        catch (ScratchCapacityException)
        {
            // A candidate or another append consumed the reservation after preflight.
            // The append failed before publishing, so the caller can retry outside its group lock.
        }

        return !(AllowsResidentFallback || recovering)
            && ThrowHelper.Throw<bool>(new ResourceExhaustedException(BackingWriteRefused, quotaLimit));
    }

    internal bool TryRetireKeyed(ReadOnlySpan<byte> key, ReadOnlySpan<byte> expected = default, ulong? hash = null)
    {
        if (BackingStore == null)
            return true;
        try
        {
            if (!expected.IsEmpty)
            {
                Span<byte> header = stackalloc byte[expected.Length];
                if (!TryReadKeyedHeader(key, header, hash) || !header.SequenceEqual(expected))
                    return true;
            }

            BackingStore.Remove(key, hash);
            return true;
        }
        catch (IOException error)
        {
            EngineLog.ScratchRecordRetirementDeferred(_logger, error);
            if (error is ScratchCapacityException || ScratchCapacityException.IsSpaceExhausted(error))
                Compaction?.RequestForRetirement();
            return false;
        }
    }

    private static PayloadStore CreateWithScratch(IServerLogger logger, long backingWriteBudget, bool allowResidentFallback, string root)
    {
        var scratch = ScratchDirectory.Create(logger, root);
        try
        {
            return new PayloadStore(scratch, backingWriteBudget, allowResidentFallback, logger);
        }
        catch
        {
            scratch.Dispose();
            throw;
        }
    }

    private static int SnapshotIndex(long record) => int.CreateTruncating(record) & (SnapshotSlots - 1);

    /// <summary>Handles an unavailable backing store by keeping the value resident when permitted.</summary>
    /// <param name="value">The value to keep resident.</param>
    /// <param name="recovering">Whether the value is being restored during recovery.</param>
    /// <returns>The resident value.</returns>
    /// <exception cref="ResourceExhaustedException">Resident fallback is disabled and the write is outside recovery.</exception>
    /// <remarks>The journal or quorum already owns committed writes.</remarks>
    private StoredValue RefuseBacking(StoredValue value, bool recovering) =>
        AllowsResidentFallback || recovering
            ? value
            : ThrowHelper.Throw<StoredValue>(new ResourceExhaustedException(BackingWriteRefused));

    private StoredValue WriteRecord(StoredValue value, StoredValue previous)
    {
        var record = previous.IsReference ? previous.ReferenceValue : checked(++_nextRecord);
        Span<byte> key = stackalloc byte[sizeof(long)];
        BinaryPrimitives.WriteInt64LittleEndian(key, record);
        var kind = value.Kind;
        if (kind is StoredValueKind.Text or StoredValueKind.Binary or StoredValueKind.Json)
        {
            BackingStore!.Set(key, value.Memory.Span);
        }
        else
        {
            Span<byte> scalar = stackalloc byte[sizeof(long)];
            BinaryPrimitives.WriteInt64LittleEndian(scalar, value.Integer);
            BackingStore!.Set(key, scalar);
        }

        InvalidateSnapshot(record);
        return StoredValue.FromReference(record, kind);
    }

    private void RetryRetirements()
    {
        if (_pendingRetirements is not { Count: > 0 } pending || Environment.TickCount64 < _retryRetirementAt)
            return;
        for (var i = 0; i < RetirementBatchSize && pending.TryPeek(out var record); i++)
        {
            if (!TryRetire(record))
                return;
            _ = pending.Dequeue();
        }
    }

    private bool TryRetire(long record)
    {
        Span<byte> key = stackalloc byte[sizeof(long)];
        BinaryPrimitives.WriteInt64LittleEndian(key, record);
        try
        {
            BackingStore!.Remove(key);
            _retryRetirementAt = 0;
            return true;
        }
        catch (IOException error)
        {
            if (_retryRetirementAt == 0)
                EngineLog.ScratchRetirementsDeferred(_logger, error);
            _retryRetirementAt = Environment.TickCount64 + RetryDelayMilliseconds;
            return false;
        }
    }

    private bool HasBackingSpace(int payloadLength, int keyLength, out long? quotaLimit)
    {
        var requested = long.CreateChecked(payloadLength) + keyLength + AppendMetadataAllowance;
        var reserve = Math.Max(BackingAppendHeadroom + AppendMetadataAllowance, requested);
        var store = BackingStore!;

        // A write can append its record directly or spill one previously resident record.
        var largestAppend = Math.Max(requested, store.LayoutBudget.HotCapacityCharge + AppendMetadataAllowance);
        var limit = Math.Min(Math.Max(0, _backingWriteBudget) - reserve, store.ScratchAppendLimit - largestAppend);
        var bytes = store.AllocatedBackingBytes;
        Compaction!.Request(bytes, limit);
        var available = !Compaction.BackingUnavailable;
        quotaLimit = available && limit >= 0 ? limit : null;
        return available && bytes <= limit;
    }

    private void InvalidateSnapshot(long record)
    {
        var index = SnapshotIndex(record);
        if (_snapshots is { } snapshots && snapshots[index].Record == record)
            snapshots[index] = default;
    }

    private StoredValue ReadBytes(ReadOnlySpan<byte> key, StoredValueKind kind)
    {
        var payload = MemoryStore.OwnedRecords.Read(BackingStore!, key, 0);
        return payload.Array is { } bytes
            ? StoredValue.FromPayloadSuffix(kind, bytes, payload.Offset)
            : ThrowHelper.Throw<StoredValue>(new InvalidDataException("Acorin payload is missing."));
    }

    private StoredValue ReadScalar(ReadOnlySpan<byte> key, StoredValueKind kind)
    {
        Span<byte> scalar = stackalloc byte[sizeof(long)];
        if (BackingStore!.Get(key, scalar, 0, out _) != scalar.Length)
            throw new InvalidDataException("Acorin payload changed during read.");
        var bits = BinaryPrimitives.ReadInt64LittleEndian(scalar);
        return kind switch
        {
            StoredValueKind.Null => default,
            StoredValueKind.Boolean => StoredValue.FromBoolean(bits == 2),
            StoredValueKind.Integer => StoredValue.FromInteger(bits),
            _ => StoredValue.FromDouble(BitConverter.Int64BitsToDouble(bits)),
        };
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Snapshot(long Record, StoredValue Value);

    internal sealed class BackingCompaction
    {
        private const int PressureWaitMilliseconds = 1000;
        private const int PressurePollMilliseconds = 4;

        private readonly MemoryStore _store;
        private readonly long _budget;
        private readonly IServerLogger _logger;
        private readonly Lock _gate = new();
        private Thread? _pending;
        private ExceptionDispatchInfo? _failure;
        private bool _stopping;
        private bool _backingUnavailable;
        private long _nextAttempt;
        private long _nextPressureAttempt;
        private long _lastPressureAllocatedBytes;
        private long _watermark;
        private long _lastBytes = -1;

        internal BackingCompaction(MemoryStore store, long budget, IServerLogger logger)
        {
            _store = store;
            _budget = budget;
            _logger = logger;
            _watermark = budget / 4;
        }

        internal bool BackingUnavailable => Volatile.Read(ref _backingUnavailable);

        internal void RequestForRetirement()
        {
            var bytes = _store.BackingBytes;
            Request(bytes, bytes - 1, false);
        }

        internal bool WaitForSpace(long limit, ref long deadline, CancellationToken cancellationToken)
        {
            // A publisher needs the same group locks that a foreground write normally holds.
            // Wait only after the failed attempt has released its group lock.
            if (deadline == 0)
                deadline = Environment.TickCount64 + PressureWaitMilliseconds;
            while (Environment.TickCount64 < deadline && !BackingUnavailable)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var bytes = _store.AllocatedBackingBytes;
                if (bytes <= limit)
                    return true;

                if (!RequestCore(true, true) && bytes == _store.BackingBytes)
                    return false;

                _ = cancellationToken.WaitHandle.WaitOne(PressurePollMilliseconds);
            }

            cancellationToken.ThrowIfCancellationRequested();
            return false;
        }

        internal void Request(long bytes, long limit, bool throwOnFailure = true)
        {
            if (bytes < Volatile.Read(ref _watermark) && bytes <= limit && Volatile.Read(ref _nextAttempt) == 0 && !_store.NeedsScratchCompaction)
                return;

            _ = RequestCore(false, throwOnFailure);
        }

        internal void Stop()
        {
            Thread? pending;
            lock (_gate)
            {
                _stopping = true;
                pending = _pending;
            }

            pending?.Join();
        }

        private bool RequestCore(bool pressure, bool throwOnFailure)
        {
            lock (_gate)
            {
                if (_stopping)
                    return false;
                if (_pending is { IsAlive: true })
                    return true;

                var now = Environment.TickCount64;
                if (!pressure && now < _nextAttempt)
                    return false;
                if (_failure is { } failure)
                {
                    if (throwOnFailure)
                        failure.Throw();
                    return false;
                }

                if (pressure)
                {
                    var allocated = _store.AllocatedBackingBytes;
                    if (now < _nextPressureAttempt && allocated >= _lastPressureAllocatedBytes)
                        return false;

                    _lastPressureAllocatedBytes = allocated;
                    _nextPressureAttempt = now + RetryDelayMilliseconds;
                }
                else if (_store.BackingBytes == _lastBytes && _nextAttempt == 0 && !_store.NeedsScratchCompaction)
                {
                    return false;
                }

                var worker = new Thread(pressure ? () => Compact(true) : () => Compact(false)) { IsBackground = true, Name = "Acorin compaction" };
                worker.Start();
                _pending = worker;
                return true;
            }
        }

        private void Compact(bool seekReclamation)
        {
            try
            {
                // The engine copies immutable records before taking its publication lock.
                var result = MemoryStore.ScratchMaintenance.Run(_store, 0, seekReclamation);
                lock (_gate)
                {
                    if (result.Published)
                    {
                        _lastBytes = result.BytesAfter;
                        Volatile.Write(ref _backingUnavailable, false);
                    }

                    if (!result.Published || _store.HasDeferredDeletions)
                    {
                        Volatile.Write(ref _nextAttempt, Environment.TickCount64 + RetryDelayMilliseconds);
                        return;
                    }

                    Volatile.Write(ref _nextAttempt, 0);
                    Volatile.Write(ref _watermark, Math.Min(_budget, result.BytesAfter + (_budget / 4)));
                }
            }
            catch (IOException error)
            {
                EngineLog.ScratchCompactionDeferred(_logger, error);
                lock (_gate)
                {
                    if (error is ScratchCapacityException || ScratchCapacityException.IsSpaceExhausted(error))
                        Volatile.Write(ref _backingUnavailable, true);
                    Volatile.Write(ref _nextAttempt, Environment.TickCount64 + RetryDelayMilliseconds);
                }
            }
            catch (Exception error)
            {
                EngineLog.ScratchCompactionFailed(_logger, error);
                lock (_gate)
                    _failure = ExceptionDispatchInfo.Capture(error);
            }
        }
    }
}
