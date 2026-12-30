using System;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Tracks the journal I/O in progress and the snapshot barrier holder, and reports a stalled journal when a wait on it is canceled.</summary>
[ThreadSafe]
internal sealed class JournalStallProbe
{
    private readonly StallSlot _gate = new();
    private readonly StallSlot _io = new();
    private readonly JournalSlowOperationReporter _reporter;
    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new instance of the <see cref="JournalStallProbe" /> class.</summary>
    /// <param name="log">The logger stall warnings go to.</param>
    /// <param name="timeProvider">
    /// The clock every recorded timestamp is taken from; readers measure them with the same clock. Its timestamps must be non-zero,
    /// since zero marks an idle slot.
    /// </param>
    internal JournalStallProbe(IServerLogger log, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        _timeProvider = timeProvider;
        _reporter = new JournalSlowOperationReporter(log, timeProvider);
    }

    /// <summary>Records that the snapshot barrier was acquired by <paramref name="holder" />.</summary>
    /// <param name="holder">The gate holder site.</param>
    /// <returns>The acquisition timestamp, taken from the probe clock.</returns>
    internal long GateAcquired(string holder) => _gate.Begin(holder, _timeProvider.GetTimestamp());

    internal void ReportBarrierHold(long acquired, string holder) => _reporter.ReportMutationGateHold(acquired, holder);

    internal void FinishFlush()
    {
        var active = _io.TryRead(out _, out var started);
        IoFinished();
        if (active)
            _reporter.ReportFsync(started);
    }

    /// <summary>Records that the snapshot barrier was released.</summary>
    internal void GateReleased() => _gate.End();

    /// <summary>Records that the journal segment I/O operation finished.</summary>
    internal void IoFinished() => _io.End();

    /// <summary>Records that a journal segment I/O operation started.</summary>
    /// <param name="operation">The operation name.</param>
    internal void IoStarted(string operation) => _ = _io.Begin(operation, _timeProvider.GetTimestamp());

    /// <summary>Logs the stall state when a wait on the journal was canceled while journal I/O or the gate is stalled.</summary>
    /// <param name="waitingFor">What the canceled wait was waiting for.</param>
    internal void ReportWaitCanceled(string waitingFor)
    {
        var ioActive = _io.TryRead(out var ioOperation, out var ioStarted);
        var gateActive = _gate.TryRead(out var gateHolder, out var gateAcquired);
        _reporter.ReportWaitCanceled(
            waitingFor,
            ioActive ? ioOperation : null,
            ioActive ? _reporter.ElapsedMsSince(ioStarted) : 0,
            gateActive ? gateHolder : null,
            gateActive ? _reporter.ElapsedMsSince(gateAcquired) : 0);
    }

    /// <summary>Reads the journal segment I/O operation in progress, if any; lock-free and allocation-free, safe from any thread.</summary>
    /// <param name="operation">The operation name, when one is in progress.</param>
    /// <param name="startedTimestamp">The probe clock timestamp taken when the operation started.</param>
    /// <returns><see langword="true" /> when an operation is in progress; <see langword="false" /> when none is or the read kept racing a writer.</returns>
    internal bool TryReadIo(out string? operation, out long startedTimestamp) => _io.TryRead(out operation, out startedTimestamp);

    /// <summary>
    /// One label and start timestamp published together with a sequence counter, so a reader never pairs a label with the
    /// timestamp of another operation. Allocation-free; writers are serialized by the code path that owns the slot.
    /// </summary>
    private sealed class StallSlot
    {
        private string? _label;
        private long _started;
        private long _version;

        internal long Begin(string label, long timestamp)
        {
            _ = Interlocked.Increment(ref _version);
            _label = label;
            _started = timestamp;
            Volatile.Write(ref _version, _version + 1);
            return timestamp;
        }

        internal void End()
        {
            _ = Interlocked.Increment(ref _version);
            _started = 0;
            Volatile.Write(ref _version, _version + 1);
        }

        internal bool TryRead(out string? label, out long started)
        {
            for (var attempt = 0; attempt < 8; attempt++)
            {
                var before = Volatile.Read(ref _version);
                if ((before & 1) != 0)
                    continue;

                var currentLabel = _label;
                var currentStarted = _started;
                Interlocked.MemoryBarrier();
                if (Volatile.Read(ref _version) != before)
                    continue;

                label = currentLabel;
                started = currentStarted;
                return currentStarted != 0;
            }

            label = null;
            started = 0;
            return false;
        }
    }
}
