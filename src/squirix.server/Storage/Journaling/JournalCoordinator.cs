using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling;

/// <summary>
/// Single-writer pipelined journal coordinator with binary frames (see
/// <see href="https://github.com/squirix/squirix/blob/4d354f443730b35ef081735a79163cd95b010d89/docs/journal-binary-format.md">the journal binary format</see>).
/// </summary>
internal sealed class JournalCoordinator : IJournalCoordinator, IJournalCoordinatorShutdown, IJournalCoordinatorAppendState, IJournalCoordinatorState,
    IJournalCoordinatorSnapshotState
{
    private const int RingCapacity = 4096;

    private static readonly TimeSpan DefaultGraceJoinFloor = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan DefaultShutdownBudget = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan DefaultStageFloor = TimeSpan.FromSeconds(1);

    private static readonly ParameterizedThreadStart RunEventLoopCallback = static state =>
    {
        if (state is JournalEventLoop eventLoop)
            eventLoop.Run();
    };

    private readonly VolatileDouble _appendLatency = new();
    private readonly JournalCoordinatorAppendPipeline _appendPipeline;

    private readonly JournalMutationBarrier _barrier;
    private readonly VolatileField<Exception> _flushLoopFailure = new();
    private readonly JournalProducerGate _producerGate = new();
    private readonly JournalSlowOperationReporter _slowOperations;

    private readonly JournalStopper _stopper;
    private long _bytes;
    private int _disposed;
    private ulong _nextSequence;
    private long _ops;

    internal JournalCoordinator(
        PersistenceOptions opt,
        State manifest,
        Ledger manifestStore,
        AsyncManualResetEvent startupGate,
        IServerLoggerFactory loggerFactory,
        TimeProvider timeProvider)
        : this(opt, manifest, manifestStore, startupGate, JournalSegmentWriterFactory.Create(), loggerFactory, timeProvider)
    {
    }

    internal JournalCoordinator(
        PersistenceOptions opt,
        State manifest,
        Ledger manifestStore,
        AsyncManualResetEvent startupGate,
        IJournalSegmentWriter segmentWriter,
        IServerLoggerFactory loggerFactory,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(segmentWriter);
        ArgumentNullException.ThrowIfNull(loggerFactory);
        var log = loggerFactory.CreateLogger<JournalCoordinator>();
        _slowOperations = new JournalSlowOperationReporter(log, timeProvider);
        GraceJoinFloor = DefaultGraceJoinFloor;
        ShutdownBudget = DefaultShutdownBudget;
        StageFloor = DefaultStageFloor;
        Options = opt;
        Ledger = manifestStore;
        StartupGate = startupGate;
        StallProbe = new JournalStallProbe(log, timeProvider);
        var probedWriter = new ProbedJournalSegmentWriter(segmentWriter, StallProbe);
        _stopper = new JournalStopper(this, probedWriter, log);
        _barrier = new JournalMutationBarrier(this);
        _appendPipeline = new JournalCoordinatorAppendPipeline(this, _producerGate, timeProvider);
        DurabilityPipeline = new JournalDurabilityCoordinator(this, this, loggerFactory.CreateLogger<JournalDurabilityCoordinator>(), _producerGate);
        var bridge = new JournalEventLoopBridge(this, DurabilityPipeline);

        // Deletions recorded before this scan are already out of its totals; subtracting them again would count less than is on disk.
        // This holds when no retention pass of this ledger is in flight: a fresh ledger publishes nothing before the coordinator opens.
        _ = manifestStore.CapacityResync.TryTake(out _, out _);
        var (segmentCount, totalBytes) = JournalReader.GetOnDiskSegmentStats(Options.DataDir);
        var currentSegmentIndex = manifest.CurrentJournal <= 0 ? 1 : manifest.CurrentJournal;

        // Taken after the factory's startup tail repair, which is the last startup step that changes the current segment.
        var activeSegment = JournalSegmentProbe.Probe(Options.DataDir, currentSegmentIndex);
        var eventLoopStartup = new JournalEventLoopStartup(currentSegmentIndex, totalBytes, segmentCount, activeSegment, manifestStore.CapacityResync);
        EventLoop = new JournalEventLoop(bridge, Ring, probedWriter, Options, eventLoopStartup, loggerFactory.CreateLogger<JournalEventLoop>(), BackgroundCancellation.Token);

        // At a full quota producers are refused before the ring, so retention must be able to wake an idle journal thread.
        manifestStore.CapacityResync.AttachWake(Ring.NotifyWorkAvailable);

        // The group-commit window runs on the system clock: on a clock nobody advances, a waiting flush would never be released.
        GroupCommit = Options.IsJournalGroupCommitEnabled
            ? new JournalDurabilityGroupCommit(
                EventLoop.FlushGroupCommitOnJournalThread,
                Ring.NotifyWorkAvailable,
                DurabilityPipeline.FailJournalPipeline,
                Options,
                TimeProvider.System,
                StallProbe.ReportWaitCanceled)
            : null;
        EventLoop.AttachGroupCommit(GroupCommit);
        _ = DirectoryEx.CreateDirectory(Options.DataDir);
        _nextSequence = JournalRecoveryScan.DetermineNextSequence(manifest, Options);
        JournalThread = new Thread(RunEventLoopCallback)
        {
            IsBackground = true,
            Name = "squirix-journal-io",
        };
        JournalThread.Start(EventLoop);
    }

    public event EventHandler? OnAppended;

    public long AppendedBytes => Interlocked.Read(ref _bytes);

    public long AppendedOps => Interlocked.Read(ref _ops);

    public bool AtHighWater => EventLoop.Policy.IsAtHighWater(EventLoop.JournalTotalBytes, EventLoop.JournalSegmentCount);

    public int CurrentSegmentIndex => EventLoop.CurrentSegmentIndex;

    public DurabilityAckRegistry DurabilityAcks { get; } = new();

    public MutableInt32 DurabilityFlushScheduledFlag { get; } = new();

    public JournalDurabilityCoordinator DurabilityPipeline { get; }

    public JournalEventLoop EventLoop { get; }

    public JournalDurabilityGroupCommit? GroupCommit { get; }

    public long HighWaterBytes => EventLoop.Policy.HighWaterBytes;

    public QuiescenceGate InFlightApplyGate { get; } = new();

    public bool IsJournalGroupCommitEnabled => Options.IsJournalGroupCommitEnabled;

    public Thread JournalThread { get; }

    public Ledger Ledger { get; }

    public long MaxBytes => EventLoop.Policy.MaxTotalBytes;

    public AsyncLock MutationGate { get; } = new();

    public ulong NextSequence => Volatile.Read(ref _nextSequence);

    public PersistenceOptions Options { get; }

    public PendingAppendRegistry PendingAppends { get; } = new();

    public MutableInt32 QueuedAppendsCounter { get; } = new();

    public double RecentAppendLatencyMs => _appendLatency.Read();

    public BoundedJournalRing Ring { get; } = new(RingCapacity);

    public JournalStallProbe StallProbe { get; }

    public AsyncManualResetEvent StartupGate { get; }

    public long UsedBytes => EventLoop.JournalTotalBytes;

    internal CancellationTokenSource BackgroundCancellation { get; } = new();

    /// <summary>Gets the number of durability flushes of pending appended data completed so far; segment-open and roll header flushes are not counted.</summary>
    internal long FlushCount => EventLoop.FlushCount;

    /// <summary>Gets the last join wait granted to the journal thread after the shutdown budget; 5 seconds unless set.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The floor is not positive.</exception>
    internal TimeSpan GraceJoinFloor
    {
        get;
        init
        {
            value.ThrowIfNegativeOrZero(nameof(value), "The grace join floor must be greater than zero.");

            field = value;
        }
    }

    /// <summary>Gets the budget shared by the shutdown stages (quiescence, marker, and join); 30 seconds unless set.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The budget is not positive.</exception>
    internal TimeSpan ShutdownBudget
    {
        get;
        init
        {
            value.ThrowIfNegativeOrZero(nameof(value), "The shutdown budget must be greater than zero.");

            field = value;
        }
    }

    /// <summary>Gets the least wait each stop stage (quiescence, marker, first join) is granted once the shutdown budget is spent; 1 second unless set.</summary>
    /// <exception cref="ArgumentOutOfRangeException">The floor is not positive.</exception>
    internal TimeSpan StageFloor
    {
        get;
        init
        {
            value.ThrowIfNegativeOrZero(nameof(value), "The stage floor must be greater than zero.");

            field = value;
        }
    }

    ulong IJournalCoordinatorAppendState.AllocateSequence(in AsyncLockOwnership ownership)
    {
        // A snapshot cut reads its watermark under the gate and relies on every covered frame being on the ring ahead of its checkpoint,
        // so a sequence is allocated (and its frame enqueued) only by a caller holding the gate. The ownership names the gate acquisition
        // it came from: this refuses, before anything is allocated or enqueued, a caller appending while the gate is free, with the
        // ownership of a barrier that already ended, or while another flow holds the gate.
        ownership.ThrowIfNotHeld(MutationGate, "journal appends must hold the mutation gate (ExecuteUnderSnapshotBarrierAsync).");

        while (true)
        {
            // _nextSequence is the next sequence to allocate: hand out the current value and advance the counter past it.
            var current = Volatile.Read(ref _nextSequence);
            if (Interlocked.CompareExchange(ref _nextSequence, current + 1UL, current) == current)
                return current;
        }
    }

    public ValueTask AppendPutAsync(JournalAppendContext ownership, CacheKey key, JournalPutPayload entryBytes, CancellationToken cancellationToken) =>
        _appendPipeline.AppendRecordCoreAsync(
            _appendPipeline.AllocateRecord(ownership.Ownership, key, JournalOperationKind.Put, in entryBytes),
            ownership.Permit,
            cancellationToken);

    public ValueTask AppendPutWithEvictionAsync(
        JournalAppendContext ownership,
        CacheKey key,
        JournalPutPayload entryBytes,
        string evictedKey,
        CancellationToken cancellationToken) => _appendPipeline.AppendRecordCoreAsync(
        _appendPipeline.AllocateRecord(ownership.Ownership, key, JournalOperationKind.Put, in entryBytes, evictedKey),
        ownership.Permit,
        cancellationToken);

    public ValueTask AppendRemoveAsync(JournalAppendContext ownership, CacheKey key, CancellationToken cancellationToken) => _appendPipeline.AppendRecordCoreAsync(
        _appendPipeline.AllocateRecord(ownership.Ownership, key, JournalOperationKind.Remove),
        ownership.Permit,
        cancellationToken);

    public ValueTask AwaitDurabilityCommitAsync(CancellationToken cancellationToken)
    {
        DurabilityPipeline.ThrowIfJournalThreadFailed();

        // A latched pipeline failure is refused above. No shutdown refusal for a grouped waiter: grouped callers wait only after a
        // completed write ack (barrier callers only over frames whose applies already returned), and write acks are completed by the
        // journal thread before it exits at the shutdown marker, so the frame is ahead of the marker and its final flush seals the
        // group commit. A caller that waits without a write-acked frame would succeed after the seal.
        if (GroupCommit != null)
            return GroupCommit.AwaitCommitAsync(cancellationToken);

        _producerGate.ThrowIfShutdownInitiated();
        return DurabilityPipeline.EnqueueFlushAsync(cancellationToken);
    }

    public ValueTask DisposeAsync() => Interlocked.Exchange(ref _disposed, 1) == 1 ? ValueTask.CompletedTask : _stopper.StopOnDisposeAsync();

    void IJournalCoordinatorAppendState.EnsureAppendAdmission(int frameLength)
    {
        // Conservative admission: a frame admitted here is never rejected for capacity by the journal thread. The caller holds
        // the mutation gate (AllocateSequence refused it otherwise), and the check runs synchronously up to this append's own Track, so no
        // other producer is admitted in between; meanwhile, the journal thread only moves appends out of the pending set.
        // - Read order: pending counters, then the journal thread's flags, then its counters. The journal thread accounts a frame's bytes (and
        //   the header and segment of an open or roll it triggers) and clears the flags before it untracks the frame, so a frame missing from
        //   the pending read is already reflected in everything read after it; and it counts a created segment before it clears the flag.
        // - Each pending frame, and this one, adds at most one segment header to the total (a roll, or the first open of a missing or empty
        //   segment; a frame that fits an empty segment never rolls right after such an open), so FileHeaderSize * (pendingCount + 1) bounds
        //   the headers added before this frame is checked.
        // - The journal thread rolls for this frame only if active + staged + frameLength exceeds the segment size. Either no roll happened
        //   since the read, so active + staged <= active + pendingBytes, or a pending frame overflowed the segment, so active + pendingBytes
        //   + frameLength overflows it too: either way the roll is predicted and the segment count checked. This holds because the active
        //   counter equals the current segment's on-disk length (as the next open sees it) whenever the segment is not open: it is seeded at
        //   startup.
        // - The segments added before this frame's roll is checked are the open of a missing current segment (OpenCreatesSegment) and the
        //   rolls of the backlog, which JournalSegmentPolicy.BoundNewSegments bounds by the backlog's bytes, not only by its count; a roll
        //   into a pre-created target the journal already counted (RollTargetCounted) adds none.
        // - Apart from that forward accounting, the counters only fall, when the journal thread subtracts the segments retention deleted. Retention
        //   deletes closed segments below the replay floor, so that never lowers the active counter, and a lower total only admits what fits.
        //   After a pipeline failure, appends are refused before they reach admission.
        var pendingBytes = PendingAppends.PendingBytes;
        var pendingCount = PendingAppends.PendingCount;
        var openCreatesSegment = EventLoop.OpenCreatesSegment;
        var rollTargetCounted = EventLoop.RollTargetCounted;
        var totalBytes = EventLoop.JournalTotalBytes;
        var activeSegmentBytes = EventLoop.ActiveSegmentWrittenBytes;
        var segmentCount = EventLoop.JournalSegmentCount;
        var snapshot = new JournalAdmissionSnapshot(pendingBytes, pendingCount, openCreatesSegment, rollTargetCounted, totalBytes, activeSegmentBytes, segmentCount);
        EventLoop.Policy.EnsureAdmissionOrThrow(in snapshot, frameLength);
    }

    public ValueTask<TResult> ExecuteAppendBarrierAsync<TState, TResult>(
        TState state,
        Func<TState, JournalAppendContext, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken) => _barrier.ExecuteAppendBarrierAsync(state, action, cancellationToken);

    public async ValueTask<TResult> ExecuteSnapshotCutAsync<TState, TBarrier, TResult>(
        TState state,
        Func<TState, ulong, CancellationToken, ValueTask<TBarrier>> captureUnderBarrier,
        Func<TState, ulong, TBarrier, CancellationToken, ValueTask<TResult>> buildOutsideBarrier,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(captureUnderBarrier);
        ArgumentNullException.ThrowIfNull(buildOutsideBarrier);
        DurabilityPipeline.ThrowIfJournalThreadFailed();
        await StartupGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        var (seqAtFlush, barrierState, checkpoint) = await CaptureSnapshotCutAsync(state, captureUnderBarrier, cancellationToken).ConfigureAwait(false);

        // A faulted or canceled checkpoint aborts the cut: nothing is built or published over frames that may never become durable.
        await DurabilityPipeline.AwaitFlushAsync(new ValueTask<TaskCompletionSource>(checkpoint), cancellationToken).ConfigureAwait(false);
        return await buildOutsideBarrier(state, seqAtFlush, barrierState, cancellationToken).ConfigureAwait(false);
    }

    public ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TResult>(
        Func<AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken) => ExecuteUnderSnapshotBarrierAsync(action, static (handler, ownership, ct) => handler(ownership, ct), cancellationToken);

    public ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TState, TResult>(
        TState state,
        Func<TState, AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
        CancellationToken cancellationToken) => _barrier.ExecuteUnderSnapshotBarrierAsync(state, action, cancellationToken);

    public ValueTask ExecuteUnderSnapshotBarrierAsync<TState>(
        TState state,
        Func<TState, AsyncLockOwnership, CancellationToken, ValueTask> action,
        CancellationToken cancellationToken) => _barrier.ExecuteUnderSnapshotBarrierAsync(state, action, cancellationToken);

    public void FailJournalPipeline(Exception reason) => DurabilityPipeline.FailJournalPipeline(reason);

    public Exception? GetJournalThreadFailure() => _flushLoopFailure.Read();

    void IJournalCoordinatorAppendState.RecordAppendMetrics(int frameLength, long startedMs)
    {
        var elapsedMs = Math.Max(0, Environment.TickCount64 - startedMs);

        // Grouped writes can now acknowledge concurrently after publication.
        lock (_appendLatency)
        {
            var currentLatency = _appendLatency.Read();
            _appendLatency.Write(currentLatency <= 0 ? elapsedMs : (currentLatency * 0.9) + (elapsedMs * 0.1));
        }

        _ = Interlocked.Add(ref _bytes, frameLength);
        _ = Interlocked.Increment(ref _ops);
        OnAppended?.Invoke(this, EventArgs.Empty);
    }

    /// <inheritdoc />
    public ValueTask StopAsync() => _stopper.StopAsync(ShutdownBudget);

    public bool TrySetJournalThreadFailure(Exception reason) => _flushLoopFailure.TryWriteIfNull(reason);

    public ValueTask WaitForStartupAsync(CancellationToken cancellationToken) => StartupGate.WaitAsync(cancellationToken);

    /// <summary>Stops the journal within <paramref name="budget" />; see <see cref="IJournalCoordinatorShutdown.StopAsync" />.</summary>
    /// <param name="budget">Shared budget of the stop stages; each stage still gets its own floor once the budget is spent.</param>
    /// <returns>A task that completes when the journal is stopped.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="budget" /> is not positive.</exception>
    /// <exception cref="TimeoutException">A stop stage did not finish in time; the journal thread and its resources stay open.</exception>
    internal ValueTask StopAsync(TimeSpan budget) => _stopper.StopAsync(budget);

    private async ValueTask<(ulong Sequence, TBarrier BarrierState, TaskCompletionSource Checkpoint)> CaptureSnapshotCutAsync<TState, TBarrier>(
        TState state,
        Func<TState, ulong, CancellationToken, ValueTask<TBarrier>> captureUnderBarrier,
        CancellationToken cancellationToken)
    {
        var holder = await DurabilityPipeline.WaitForSnapshotCutAdmissionAsync(cancellationToken).ConfigureAwait(false);
        var acquiredTimestamp = StallProbe.GateAcquired(nameof(ExecuteSnapshotCutAsync));
        try
        {
            // Sequences are allocated and frames enqueued only under the gate, so a checkpoint published here
            // sits on the FIFO ring behind every frame the captured sequence covers; its ack is awaited after release.
            var checkpoint = await DurabilityPipeline.PublishFlushAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var sequence = NextSequence > 0 ? NextSequence - 1UL : 0UL;
                var barrierState = await captureUnderBarrier(state, sequence, cancellationToken).ConfigureAwait(false);
                return (sequence, barrierState, checkpoint);
            }
            catch
            {
                DurabilityPipeline.DetachDurabilityAck(checkpoint);
                throw;
            }
        }
        finally
        {
            _barrier.ExitMutationGate(holder, acquiredTimestamp, nameof(ExecuteSnapshotCutAsync));
        }
    }

    /// <summary>Append encoding and ring enqueue for a journal coordinator.</summary>
    [Immutable]
    private sealed class JournalCoordinatorAppendPipeline
    {
        private readonly IJournalCoordinatorAppendState _owner;
        private readonly JournalProducerGate _producerGate;
        private readonly TimeProvider _timeProvider;

        internal JournalCoordinatorAppendPipeline(IJournalCoordinatorAppendState owner, JournalProducerGate producerGate, TimeProvider timeProvider)
        {
            _owner = owner;
            _producerGate = producerGate;
            _timeProvider = timeProvider;
        }

        internal JournalRecord AllocateRecord(
            AsyncLockOwnership ownership,
            CacheKey key,
            JournalOperationKind operation,
            in JournalPutPayload putEntryBytes = default,
            string? evictedKey = null)
        {
            // Allocated before renting: a caller refused for not holding the gate leaves no record out of the pool.
            var sequence = _owner.AllocateSequence(in ownership);
            var record = JournalRecord.RentForAppend();
            record.Sequence = sequence;
            record.UnixMs = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
            record.Operation = operation;
            record.Key = key;
            record.PutPayload = putEntryBytes;
            record.EvictedKey = evictedKey;
            return record;
        }

        internal async ValueTask AppendRecordCoreAsync(JournalRecord record, JournalAppendContext.IPermit? permit, CancellationToken cancellationToken)
        {
            _owner.DurabilityPipeline.ThrowIfJournalThreadFailed();
            await _owner.StartupGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var encode = BinaryJournalCodec.PrepareEncode(record);
                if (encode.BodyLength > JournalSegmentLimits.MaxFramePayloadBytes)
                    throw new JournalCapacityExceededException("journal frame exceeds the format limit.");

                var frameLen = JournalFraming.FrameTotalLength(encode.BodyLength);

                // Refused before the buffer is rented, the frame is tracked, or its idempotency stamp is reported: nothing reaches the ring.
                _owner.EnsureAppendAdmission(frameLen);
                var appendAck = _owner.Options.IsJournalGroupCommitEnabled ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) : null;
                var item = JournalAppendEncoder.EncodeAppend(record, in encode, appendAck);
                var startedMs = Environment.TickCount64;
                await EnqueueAppendAsync(item, permit, cancellationToken).ConfigureAwait(false);

                _owner.RecordAppendMetrics(frameLen, startedMs);
            }
            finally
            {
                record.ReturnToAppendPool();
            }
        }

        /// <summary>Waits for the journal thread's write ack of a frame already on the ring.</summary>
        /// <param name="appendAck">Write ack of the enqueued frame.</param>
        /// <returns>An asynchronous operation.</returns>
        /// <exception cref="JournalPostEnqueueFaultException">Shutdown or the failure latch faulted the ack; the frame may still become durable.</exception>
        /// <exception cref="JournalCapacityExceededException">The journal thread rejected the frame before writing it.</exception>
        private static async ValueTask AwaitWriteAckAfterEnqueueAsync(TaskCompletionSource appendAck)
        {
            try
            {
                await appendAck.Task.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not JournalCapacityExceededException)
            {
                // Past the ring enqueue the caller cannot treat the fault as a failed append: mark it so it is reported as commit-unknown.
                throw new JournalPostEnqueueFaultException(JournalPostEnqueueFaultException.WriteAckFaultedMessage, ex);
            }
        }

        private async ValueTask EnqueueAppendAsync(JournalWorkItem item, JournalAppendContext.IPermit? permit, CancellationToken cancellationToken)
        {
            var appendAck = item.Ack;
            try
            {
                await EnqueueTrackedAppendAsync(item, item.FrameBytes!, item.FrameLength, appendAck, permit, cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                // A drain can fault the private ack before the ring accepts the frame. The enqueue failure is reported to the
                // caller here, so the normal write-ack wait below will never run; observe even a drain still finishing its ack.
                if (appendAck != null)
                    _ = appendAck.Task.CaptureFailureAsync().AsTask();

                throw;
            }

            if (appendAck != null)
            {
                // The frame is on the ring in sequence order. Its key lease and in-flight slot remain held through apply.
                permit?.ReleaseGate();
                await AwaitWriteAckAfterEnqueueAsync(appendAck).ConfigureAwait(false);
            }
        }

        private async ValueTask EnqueueTrackedAppendAsync(
            JournalWorkItem item,
            byte[] frameBytes,
            int frameLength,
            TaskCompletionSource? trackAck,
            JournalAppendContext.IPermit? permit,
            CancellationToken cancellationToken)
        {
            // Increment first (as before): the slot is owned from admission, so a drain racing
            // below always balances. The Track-failure path compensates symmetrically.
            _ = Interlocked.Increment(ref _owner.QueuedAppendsCounter.Value);
            try
            {
                // Track before the ring enqueue (and its semaphore wait) so the fail-fast latch,
                // not the semaphore, bounds producers after a failure drain.
                _owner.PendingAppends.Track(item, frameBytes, frameLength, trackAck);
            }
            catch
            {
                // Fail-fast after a drain: the frame never entered the ring, so compensate the
                // slot and return the rented buffer here. Surface the pipeline failure, not the latch.
                _ = Interlocked.Decrement(ref _owner.QueuedAppendsCounter.Value);
                PayloadBuffer.Release(frameBytes);
                _owner.DurabilityPipeline.ThrowIfJournalThreadFailed();
                throw;
            }

            _producerGate.Enter();
            try
            {
                // Shutdown rejection lands in the same cleanup below: the frame never entered
                // the ring, so the buffer and the queued-append slot are released here.
                _producerGate.ThrowIfShutdownInitiated();
                if (permit == null)
                {
                    await _owner.Ring.EnqueueAsync(item, cancellationToken, _owner.DurabilityPipeline.ThrowIfJournalThreadFailedCheck).ConfigureAwait(false);
                }
                else
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    permit.Consume();
                    _owner.Ring.PublishReserved(item, _owner.DurabilityPipeline.ThrowIfJournalThreadFailedCheck);
                }
            }
            catch when (_owner.PendingAppends.Untrack(item, out _))
            {
                PayloadBuffer.Release(frameBytes);
                _ = Interlocked.Decrement(ref _owner.QueuedAppendsCounter.Value);
                throw;
            }
            finally
            {
                _producerGate.Exit();
            }
        }
    }

    /// <summary>
    /// Forwards <see cref="IJournalEventLoopHost" /> callbacks from <see cref="JournalEventLoop" />
    /// to <see cref="JournalCoordinator" /> without the coordinator implementing the interface directly.
    /// </summary>
    [Immutable]
    private sealed class JournalEventLoopBridge : IJournalEventLoopHost
    {
        private readonly JournalCoordinator _coordinator;
        private readonly JournalDurabilityCoordinator _durabilityPipeline;

        internal JournalEventLoopBridge(JournalCoordinator coordinator, JournalDurabilityCoordinator durabilityPipeline)
        {
            _coordinator = coordinator;
            _durabilityPipeline = durabilityPipeline;
        }

        PendingAppendRegistry IJournalEventLoopHost.PendingAppends => _coordinator.PendingAppends;

        void IJournalEventLoopHost.CompleteDurabilityCheckpoint(JournalWorkItem item) => _durabilityPipeline.CompleteCheckpointOnJournalThread(item);

        void IJournalEventLoopHost.DecrementQueuedAppends() => _ = Interlocked.Decrement(ref _coordinator.QueuedAppendsCounter.Value);

        void IJournalEventLoopHost.FailPipeline(Exception reason) => _durabilityPipeline.FailJournalPipeline(reason);

        void IJournalEventLoopHost.PublishRoll(int targetSegmentIndex)
        {
            var sequence = Volatile.Read(ref _coordinator._nextSequence);
            _coordinator.Ledger.EnqueueRoll(targetSegmentIndex, sequence, _durabilityPipeline.OnManifestRollSucceeded, _durabilityPipeline.OnManifestRollFailed);
        }

        void IJournalEventLoopHost.SetNextSequence(ulong value) => Volatile.Write(ref _coordinator._nextSequence, value);

        void IJournalEventLoopHost.ThrowIfJournalThreadFailed() => _durabilityPipeline.ThrowIfJournalThreadFailed();
    }

    /// <summary>Controls admission, release and hold-time measurement for mutation barrier acquisitions.</summary>
    [Immutable]
    private sealed class JournalMutationBarrier
    {
        private readonly Action _checkReservation;
        private readonly JournalCoordinator _owner;

        internal JournalMutationBarrier(JournalCoordinator owner)
        {
            _owner = owner;
            _checkReservation = CheckReservation;
        }

        internal async ValueTask<TResult> ExecuteAppendBarrierAsync<TState, TResult>(
            TState state,
            Func<TState, JournalAppendContext, CancellationToken, ValueTask<TResult>> action,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(action);
            await _owner.StartupGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            using var permit = new AppendPermit(this);
            await permit.ReserveAsync(cancellationToken).ConfigureAwait(false);
            var (guard, timestamp) = await EnterSnapshotBarrierAsync(cancellationToken).ConfigureAwait(false);
            permit.Attach(guard, timestamp);
            return await action(state, new JournalAppendContext(guard.Ownership, permit), cancellationToken).ConfigureAwait(false);
        }

        internal async ValueTask<TResult> ExecuteUnderSnapshotBarrierAsync<TState, TResult>(
            TState state,
            Func<TState, AsyncLockOwnership, CancellationToken, ValueTask<TResult>> action,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(action);
            var (gateGuard, acquiredTimestamp) = await EnterSnapshotBarrierAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                return await action(state, gateGuard.Ownership, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ExitMutationGate(gateGuard, acquiredTimestamp, nameof(ExecuteUnderSnapshotBarrierAsync));
            }
        }

        internal async ValueTask ExecuteUnderSnapshotBarrierAsync<TState>(
            TState state,
            Func<TState, AsyncLockOwnership, CancellationToken, ValueTask> action,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(action);
            var (gateGuard, acquiredTimestamp) = await EnterSnapshotBarrierAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await action(state, gateGuard.Ownership, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ExitMutationGate(gateGuard, acquiredTimestamp, nameof(ExecuteUnderSnapshotBarrierAsync));
            }
        }

        internal void ExitMutationGate(AsyncLockHolder gateGuard, long acquiredTimestamp, string operation)
        {
            _owner.StallProbe.GateReleased();
            gateGuard.Dispose();
            _owner._slowOperations.ReportMutationGateHold(acquiredTimestamp, operation);
        }

        private void CheckReservation()
        {
            _owner.DurabilityPipeline.ThrowIfJournalThreadFailed();
            ObjectDisposedException.ThrowIf(_owner.Ring.IsDisposed, _owner);
            _owner._producerGate.ThrowIfShutdownInitiated();
        }

        private async ValueTask<(AsyncLockHolder GateGuard, long AcquiredTimestamp)> EnterSnapshotBarrierAsync(CancellationToken cancellationToken)
        {
            _owner.DurabilityPipeline.ThrowIfJournalThreadFailed();

            AsyncLockHolder gateGuard;
            try
            {
                await _owner.StartupGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                gateGuard = await _owner.MutationGate.LockAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (ObjectDisposedException ex)
            {
                throw new InvalidOperationException("journal coordinator is disposed.", ex);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _owner.StallProbe.ReportWaitCanceled("journal barrier");
                throw;
            }

            return (gateGuard, _owner.StallProbe.GateAcquired(nameof(ExecuteUnderSnapshotBarrierAsync)));
        }

        [Mutable]
        private sealed class AppendPermit : JournalAppendContext.IPermit, IDisposable
        {
            private readonly JournalMutationBarrier _barrier;
            private readonly JournalCoordinator _journal;
            private AsyncLockHolder? _guard;
            private bool _reserved;
            private long _timestamp;

            internal AppendPermit(JournalMutationBarrier barrier)
            {
                _barrier = barrier;
                _journal = barrier._owner;
            }

            public void Consume()
            {
                if (!_reserved)
                    throw new InvalidOperationException("The append permit was already consumed.");

                // The tracked enqueue has entered its own producer scope. From here the ring
                // publishes or refunds the slot even if the failure check throws.
                _reserved = false;
                _journal.Ring.EndReservation(true);
            }

            public void Dispose()
            {
                ReleaseGate();
                if (!_reserved)
                    return;

                _reserved = false;
                _journal._producerGate.Enter();
                try
                {
                    // A parked gate waiter can outlive the ring. Shutdown owns all remaining credits.
                    if (!_journal._producerGate.IsShutdownInitiated)
                        _journal.Ring.EndReservation(false);
                }
                finally
                {
                    _journal._producerGate.Exit();
                }
            }

            public void ReleaseGate()
            {
                if (_guard is not { } guard)
                    return;
                _guard = null;
                _barrier.ExitMutationGate(guard, _timestamp, nameof(ExecuteAppendBarrierAsync));
            }

            internal void Attach(AsyncLockHolder guard, long timestamp)
            {
                _guard = guard;
                _timestamp = timestamp;
            }

            internal async ValueTask ReserveAsync(CancellationToken token)
            {
                // Quiesce the semaphore wait, never the subsequent wait for the mutation gate.
                _journal._producerGate.Enter();
                try
                {
                    _barrier.CheckReservation();
                    await _journal.Ring.ReserveAsync(_barrier._checkReservation, token).ConfigureAwait(false);
                    _reserved = true;
                }
                catch (ObjectDisposedException error) when (error is not JournalShutdownRefusedException)
                {
                    throw new InvalidOperationException("journal coordinator is disposed.", error);
                }
                finally
                {
                    _journal._producerGate.Exit();
                }
            }
        }
    }

    /// <summary>Records every segment I/O call in a <see cref="JournalStallProbe" /> so a stalled journal thread is visible while it is blocked.</summary>
    [Immutable]
    private sealed class ProbedJournalSegmentWriter : IJournalSegmentWriter
    {
        private readonly IJournalSegmentWriter _inner;
        private readonly JournalStallProbe _probe;

        internal ProbedJournalSegmentWriter(IJournalSegmentWriter inner, JournalStallProbe probe)
        {
            ArgumentNullException.ThrowIfNull(inner);
            ArgumentNullException.ThrowIfNull(probe);
            _inner = inner;
            _probe = probe;
        }

        public long Length => _inner.Length;

        public void Dispose() => _inner.Dispose();

        public void FlushToDisk()
        {
            _probe.IoStarted(nameof(FlushToDisk));
            try
            {
                _inner.FlushToDisk();
            }
            finally
            {
                _probe.IoFinished();
            }
        }

        public void OpenSegment(string path, bool append)
        {
            _probe.IoStarted(nameof(OpenSegment));
            try
            {
                _inner.OpenSegment(path, append);
            }
            finally
            {
                _probe.IoFinished();
            }
        }

        public void Truncate(long length)
        {
            _probe.IoStarted(nameof(Truncate));
            try
            {
                _inner.Truncate(length);
            }
            finally
            {
                _probe.IoFinished();
            }
        }

        public void Write(ReadOnlySpan<byte> buffer, long fileOffset)
        {
            _probe.IoStarted(nameof(Write));
            try
            {
                _inner.Write(buffer, fileOffset);
            }
            finally
            {
                _probe.IoFinished();
            }
        }
    }
}
