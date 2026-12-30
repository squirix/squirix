using System;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>Owns the hosted WAL from its verified recovery prefix through the final apply.</summary>
internal sealed class WalCoordinator : IJournalCoordinator, IJournalCoordinatorShutdown, IWalReadySource, IJournalStallProbeSource
{
    private readonly AsyncLock _barrier = new();
    private readonly TaskCompletionSource _finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly IServerLogger _log;
    private readonly JournalSegmentPolicy _policy;
    private readonly AsyncManualResetEvent _startup;
    private readonly WalSegmentStore _store;
    private readonly WalGroupWriter _writer;
    private long _bytes;
    private long _flushes;
    private int _largest;
    private double _latency;
    private long _records;

    internal WalCoordinator(
        PersistenceOptions options,
        Ledger ledger,
        (WalRecovery Recovery, AsyncManualResetEvent Gate) startup,
        int lanes,
        IServerLoggerFactory logs,
        TimeProvider clock,
        IJournalSegmentWriter? device = null)
    {
        _policy = new JournalSegmentPolicy(options);
        _startup = startup.Gate;
        IsJournalGroupCommitEnabled = options.IsJournalGroupCommitEnabled;
        _log = logs.CreateLogger<WalCoordinator>();
        StallProbe = new JournalStallProbe(_log, clock);
        var prefix = startup.Recovery.NextSequence - 1;
        var depth = Math.Max(2, PersistenceOptions.MaxGroupCommitBatch / lanes);
        var apply = new WalApplyWindow(checked(lanes * depth), prefix);
        var memory = Math.Max(WalReservation.MemoryBound(JournalSegmentLimits.MaxFramePayloadBytes, 1), 2L * options.JournalWriteBatch);
        ReadyQueue = new WalReadyQueue(lanes, depth, memory, MaxBytes, _policy.MaxSegmentBytes, clock, apply) { StallProbe = StallProbe };
        _store = new WalSegmentStore(options.DataDir, ledger, ReadyQueue, startup.Recovery) { MaxSegments = _policy.MaxSegmentCount, Committed = Record };
        var window = new WalFlushWindow(options.JournalGroupCommitMaxBatch, options.JournalWriteBatch, options.JournalGroupCommitMaxWait.GetValueOrDefault());
        var file = new ProbedJournalSegmentWriter(device ?? JournalSegmentWriterFactory.Create(), StallProbe);
        try
        {
            _writer = new WalGroupWriter(ReadyQueue, file, null, window, prefix, _store);
            var thread = new Thread(Run) { IsBackground = true, Name = "squirix WAL" };
            thread.Start();
        }
        catch
        {
            file.Dispose();
            throw;
        }
    }

    public event EventHandler? OnAppended;

    public long AppendedBytes => Volatile.Read(ref _bytes);

    public long AppendedOps => Volatile.Read(ref _records);

    public bool AtHighWater => _policy.IsAtHighWater(UsedBytes, _store.Count);

    public int CurrentSegmentIndex => _store.Current;

    public long HighWaterBytes => _policy.HighWaterBytes;

    public QuiescenceGate InFlightApplyGate => ReadyQueue.ApplyWindow!.Gate;

    public bool IsJournalGroupCommitEnabled { get; }

    public long MaxBytes => _policy.MaxTotalBytes;

    public ulong NextSequence => _writer.DurableThrough + 1;

    public WalReadyQueue ReadyQueue { get; }

    public double RecentAppendLatencyMs => Volatile.Read(ref _latency);

    public JournalStallProbe StallProbe { get; }

    public long UsedBytes => ReadyQueue.DiskBytes;

    internal TimeSpan ShutdownBudget { get; init; } = TimeSpan.FromSeconds(30);

    internal TimeSpan GracePeriod { get; init; }

    internal bool WriterStopped => _finished.Task.IsCompleted;

    internal long FlushCount => Volatile.Read(ref _flushes);

    internal int LargestBatch => Volatile.Read(ref _largest);

    internal WalRecovery Recovery => _store.Recovery;

    public ValueTask AppendPutAsync(JournalAppendContext ownership, CacheKey key, JournalPutPayload entryBytes, CancellationToken cancellationToken) =>
        AppendAsync(ownership, key, entryBytes, null, JournalOperationKind.Put, cancellationToken);

    public ValueTask AppendPutWithEvictionAsync(JournalAppendContext ownership, CacheKey key, JournalPutPayload entryBytes, string evictedKey, CancellationToken cancellationToken) =>
        AppendAsync(ownership, key, entryBytes, evictedKey, JournalOperationKind.Put, cancellationToken);

    public ValueTask AppendRemoveAsync(JournalAppendContext ownership, CacheKey key, CancellationToken cancellationToken) =>
        AppendAsync(ownership, key, default, null, JournalOperationKind.Remove, cancellationToken);

    public async ValueTask AwaitDurabilityCommitAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(ReadyQueue.Stopped && ReadyQueue.Failure == null, this);
        IJournalDurabilityCoordinator durability = ReadyQueue;
        try
        {
            await durability.AwaitDurabilityCommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            StallProbe.ReportWaitCanceled(IsJournalGroupCommitEnabled ? "group commit" : "durability commit");
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            var joining = ReadyQueue.Stopped && !_finished.Task.IsCompleted;
            try
            {
                await StopAsync().ConfigureAwait(false);
            }
            catch (TimeoutException) when (joining && ReadyQueue.Failure == null)
            {
                await StopAsync().ConfigureAwait(false);
            }
        }
        catch (Exception error) when (error is TimeoutException || ReadyQueue.Failure != null)
        {
            DiagnosticsLog.JournalStopFailedOnDispose(_log, error);
        }
        finally
        {
            if (_finished.Task.IsCompleted)
                _writer.Dispose();
            _barrier.Dispose();
        }
    }

    public async ValueTask<TResult> ExecuteSnapshotCutAsync<TState, TBarrier, TResult>(
        TState state,
        Func<TState, ulong, CancellationToken, ValueTask<TBarrier>> captureUnderBarrier,
        Func<TState, ulong, TBarrier, CancellationToken, ValueTask<TResult>> buildOutsideBarrier,
        CancellationToken cancellationToken)
    {
        await WaitForStartupAsync(cancellationToken).ConfigureAwait(false);
        TBarrier captured;
        ulong prefix;
        using (await EnterBarrierAsync(nameof(ExecuteSnapshotCutAsync), cancellationToken).ConfigureAwait(false))
        {
            (prefix, captured) = await _writer.CaptureAsync(
                (state, captureUnderBarrier),
                static async (args, through, token) => (through, await args.captureUnderBarrier(args.state, through, token).ConfigureAwait(false)),
                cancellationToken).ConfigureAwait(false);
        }

        return await buildOutsideBarrier(state, prefix, captured, cancellationToken).ConfigureAwait(false);
    }

    public ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TResult>(
        Func<AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken) => ExecuteUnderSnapshotBarrierAsync(action, static (handler, ownership, token) => handler(ownership, token), cancellationToken);

    public async ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TState, TResult>(
        TState state,
        Func<TState, AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken)
    {
        using var lease = await EnterBarrierAsync(nameof(ExecuteUnderSnapshotBarrierAsync), cancellationToken).ConfigureAwait(false);
        return await action(state, lease.Ownership, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask ExecuteUnderSnapshotBarrierAsync<TState>(
        TState state,
        Func<TState, AsyncLockOwnership, CancellationToken, ValueTask> action,
        CancellationToken cancellationToken)
    {
        using var lease = await EnterBarrierAsync(nameof(ExecuteUnderSnapshotBarrierAsync), cancellationToken).ConfigureAwait(false);
        await action(state, lease.Ownership, cancellationToken).ConfigureAwait(false);
    }

    public void FailJournalPipeline(Exception reason)
    {
        ReadyQueue.Latch(reason);
        _ = ReadyQueue.ApplyWindow!.ReleaseWaiters(ReadyQueue.Failure!);
    }

    public Exception? GetJournalThreadFailure() => ReadyQueue.Failure;

    public ValueTask StopAsync() => StopAsync(ShutdownBudget);

    public ValueTask WaitForStartupAsync(CancellationToken cancellationToken) => _startup.WaitAsync(cancellationToken);

    internal Task WaitForWriterAsync(TimeSpan timeout, CancellationToken token) => _finished.Task.WaitAsync(timeout, TimeProvider.System, token);

    internal async ValueTask StopAsync(TimeSpan budget)
    {
        var failedBeforeStop = ReadyQueue.Failure != null;
        ReadyQueue.Close();
        using var timeout = new CancellationTokenSource(budget);
        try
        {
            await _finished.Task.WaitAsync(timeout.Token).ConfigureAwait(false);
            await InFlightApplyGate.WaitAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException error) when (timeout.IsCancellationRequested)
        {
            var expired = new TimeoutException("WAL drain timed out.", error);
            await HandleTimeoutAsync(expired).ConfigureAwait(false);
        }

        if (ReadyQueue.Failure is { } failure)
        {
            DiagnosticsLog.JournalFailureSurfacedOnStop(_log, failedBeforeStop, failure);
            ExceptionDispatchInfo.Throw(failure);
        }
    }

    private async Task HandleTimeoutAsync(TimeoutException expired)
    {
        var pending = ReadyQueue.Outstanding;
        var released = ReadyQueue.ApplyWindow!.ReleaseWaiters(expired);
        if (_finished.Task.IsCompleted)
        {
            DiagnosticsLog.JournalInFlightApplyWaitTimedOut(_log);
            throw expired;
        }

        DiagnosticsLog.JournalThreadJoinTimedOut(_log, released, pending);
        if (GracePeriod > TimeSpan.Zero)
        {
            using var grace = new CancellationTokenSource(GracePeriod);
            try
            {
                await _finished.Task.WaitAsync(grace.Token).ConfigureAwait(false);
                await InFlightApplyGate.WaitAsync(grace.Token).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (grace.IsCancellationRequested)
            {
                // Report the original timeout below.
            }
        }

        DiagnosticsLog.JournalThreadLeakedOnShutdownTimeout(_log, released, ReadyQueue.Outstanding);
        throw expired;
    }

    private async ValueTask<BarrierLease> EnterBarrierAsync(string holder, CancellationToken token)
    {
        try
        {
            var lease = await _barrier.LockAsync(token).ConfigureAwait(false);
            return new BarrierLease(lease, StallProbe, holder, StallProbe.GateAcquired(holder));
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            StallProbe.ReportWaitCanceled("journal barrier");
            throw;
        }
    }

    private async ValueTask AppendAsync(JournalAppendContext ownership, CacheKey key, JournalPutPayload payload, string? victim, JournalOperationKind operation, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(ReadyQueue.Stopped && ReadyQueue.Failure == null, this);
        ownership.Ownership.ThrowIfNotHeld(_barrier, "Direct WAL append requires the snapshot barrier.");
        await WaitForStartupAsync(token).ConfigureAwait(false);
        var bound = checked(BinaryJournalCodec.FixedPrefixSize + Encoding.UTF8.GetByteCount(key.Namespace) + Encoding.UTF8.GetByteCount(key.Key) +
            payload.Length + (victim == null ? 0 : sizeof(ushort) + Encoding.UTF8.GetByteCount(victim)));
        var reservation = await ReadyQueue.TakeAsync(0, bound, token).ConfigureAwait(false);
        var record = new JournalRecord
        {
            Key = key,
            Operation = operation,
            UnixMs = ReadyQueue.Clock.GetUtcNow().ToUnixTimeMilliseconds(),
            PutPayload = payload,
            EvictedKey = victim,
        };
        reservation.Publish([record]);
        _ = await reservation.ApplyAsync(0, static (value, _) => ValueTask.FromResult(value)).ConfigureAwait(false);
    }

    private void Record(int records, int bytes, double milliseconds)
    {
        Volatile.Write(ref _records, _records + records);
        Volatile.Write(ref _bytes, _bytes + bytes);
        Volatile.Write(ref _flushes, _flushes + 1);
        Volatile.Write(ref _largest, Math.Max(_largest, records));
        Volatile.Write(ref _latency, _latency <= 0 ? milliseconds : (_latency * 0.9) + (milliseconds * 0.1));
        OnAppended?.Invoke(this, EventArgs.Empty);
    }

    private void Run()
    {
        try
        {
            _writer.Run();
        }
        catch (Exception error)
        {
            ReadyQueue.Latch(error);
        }
        finally
        {
            _ = _finished.TrySetResult();
        }
    }

    private readonly record struct BarrierLease(AsyncLockHolder Lease, JournalStallProbe Probe, string Holder, long Started) : IDisposable
    {
        internal AsyncLockOwnership Ownership => Lease.Ownership;

        public void Dispose()
        {
            Probe.GateReleased();
            Lease.Dispose();
            Probe.ReportBarrierHold(Started, Holder);
        }
    }
}
