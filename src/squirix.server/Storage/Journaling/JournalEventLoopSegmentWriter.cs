using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Segment rolls, batching, and frame writes for the journal event loop.</summary>
[Immutable]
internal sealed class JournalEventLoopSegmentWriter
{
    private const string AcklessCapacityRejectionMessage = "journal thread rejected an admitted append without an ack for exceeding journal capacity; the frame was not written.";

    private readonly List<PendingAppendEntry> _completedAppends = [];
    private readonly IJournalEventLoopState _owner;
    private readonly IJournalEventLoopRollState _roll;
    private readonly JournalRollTargetProvisioner _rollTarget;

    internal JournalEventLoopSegmentWriter(IJournalEventLoopState owner, IJournalEventLoopRollState roll)
    {
        _owner = owner;
        _roll = roll;
        _rollTarget = new JournalRollTargetProvisioner(owner, roll);
    }

    internal void FlushWriteBatch(bool notifyGroupCommit = false)
    {
        if (_owner.WriteBatch.IsEmpty)
            return;

        var registry = _owner.Host.PendingAppends;
        if (registry.WasDrained())
        {
            // Only this journal thread completes staged items individually. An external drain takes
            // every item and permanently latches Failure under the registry lock, so checking that
            // latch covers the whole batch without probing each item. FaultWaiters takes no item.
            // A post-write re-check below covers a drain landing mid-write.
            DropAbandonedBatch();
            return;
        }

        var span = _owner.WriteBatch.ActiveSpan;
        var offset = _owner.ActiveSegmentWrittenBytes;
        WriteBatchSpan(span, offset);

        // Re-check after the writing: a drain may have landed mid-write and faulted the staged acks.
        // Truncating the just-written span keeps faulted frames from replaying; the completions below
        // stay idempotent (Untrack-gated release, TrySet* acks), so this only removes bytes.
        if (registry.WasDrained())
        {
            TruncateActiveSegmentAfterFailedFrame(offset);
            DropAbandonedBatch();
            return;
        }

        CompleteWriteBatch(span.Length, offset, notifyGroupCommit);
        return;

        void DropAbandonedBatch()
        {
            var failure = registry.Failure ?? new InvalidOperationException("journal I/O thread failed.");
            for (var i = 0; i < _owner.WriteBatch.PendingAppends.Count; i++)
                FailAppendWorkItem(_owner.WriteBatch.PendingAppends[i], failure);

            _owner.WriteBatch.Clear();
        }
    }

    internal bool ProcessJournalWorkItem(JournalWorkItem item)
    {
        if (item.Kind == JournalWorkKind.Append)
        {
            ProcessAppend(item);
            return false;
        }

        if (item.Kind == JournalWorkKind.DurabilityCheckpoint)
        {
            FlushWriteBatch();
            _owner.Host.CompleteDurabilityCheckpoint(item);
            return false;
        }

        if (item.Kind != JournalWorkKind.Shutdown)
            throw new InvalidOperationException("Unknown journal work kind.");
        FlushWriteBatch();
        _owner.FlushToDisk();

        // The final flush covered every frame written before the marker, so grouped waiters of those frames are durable.
        _ = _owner.GroupCommit?.SealAfterFinalFlush();
        return true;
    }

    /// <summary>Lowers the capacity counters by the segments retention deleted since the last call. Journal thread only.</summary>
    internal void ReleaseDeletedSegmentCapacity()
    {
        if (!_owner.CapacityResync.TryTake(out var segments, out var bytes))
            return;

        // Retention deletes only closed segments below the replay floor, so exactly their counted bytes and files leave the totals. Clamped, because a
        // segment the startup scan could not measure was counted without bytes.
        _owner.SetJournalTotalBytes(Math.Max(0L, _owner.JournalTotalBytes - bytes));
        _roll.SetJournalSegmentCount(Math.Max(0, _roll.JournalSegmentCount - segments));
    }

    internal bool TryAcceptAppendIntoBatch(JournalWorkItem item, out bool rollDeferred)
    {
        rollDeferred = false;
        if (RejectAbandonedAppend(item))
            return true;

        try
        {
            // Rejected before the roll decision: a roll can never make a frame larger than an empty segment fit, so each retry
            // after a completed roll would roll again, one new segment and manifest publication each.
            _owner.Policy.EnsureFitsEmptySegmentOrThrow(item.FrameLength);
            EnsureSegmentOpen();
            var needsRoll = ShouldRollSegmentForAppend(item.FrameLength);
            var headerDelta = _rollTarget.GetAppendHeaderDelta(needsRoll, out var existingTargetLength);
            var rollTargetPreexists = existingTargetLength != null;
            var requiredBytes = item.FrameLength + headerDelta;
            _owner.Policy.EnsureAppendCapacityOrThrow(GetEffectiveJournalTotalBytes(), requiredBytes);
            if (needsRoll)
            {
                FlushWriteBatch();
                BeginSegmentRollOnJournalThread(rollTargetPreexists);
                rollDeferred = true;
                return false;
            }

            if (_owner.WriteBatch.TryStageAppend(in item))
                return true;

            FlushWriteBatch();
            return _owner.WriteBatch.TryStageAppend(in item);
        }
        catch (JournalCapacityExceededException ex)
        {
            FailAppendWorkItem(item, ex);

            // An ack-less append was already reported queued to its producer and nobody observes its outcome: dropping it
            // here would let the next durability checkpoint report it durable. The pipeline fails loudly instead,
            // because the journal thread loop latches this exception type through FailPipeline.
            return item.Ack == null ? throw new InvalidOperationException(AcklessCapacityRejectionMessage, ex) : true;
        }
    }

    internal bool TryCompletePendingSegmentRoll()
    {
        if (!_roll.TryConsumeSegmentRollCompletion())
            return false;

        CompleteSegmentRollOnJournalThread();
        return true;
    }

    private void BeginSegmentRollOnJournalThread(bool rollTargetPreexists)
    {
        if (_roll.SegmentRollInFlight)
            return;

        _owner.FlushToDisk();

        // The roll target segment is created durably before the manifest advertises
        // CurrentJournal = target, so a crash can never leave the manifest ahead of the last
        // available segment. The active segment stays on the old full segment until
        // the manifest publication succeeds, which keeps deferring appending via ShouldRollSegmentForAppend.
        var targetSegmentIndex = _roll.CurrentSegmentIndex + 1;
        var targetPath = _rollTarget.BuildRollTargetPath();

        // Roll capacity uses in-memory counters maintained by the single journal-thread writer instead
        // of rescanning the directory (two EnumerateFiles passes plus a stat per segment) on the hot
        // roll path. The counters are seeded at startup and lowered when retention deletes segments.
        // A pre-created target from a crashed roll is already counted, so it must not consume another slot.
        if (rollTargetPreexists)
            _owner.Policy.EnsurePrecreatedRollCapacityOrThrow(_roll.JournalSegmentCount, _owner.JournalTotalBytes);
        else
            _owner.Policy.EnsureRollCapacityOrThrow(_roll.JournalSegmentCount, _owner.JournalTotalBytes);

        _rollTarget.PrepareRollTargetSegment(targetSegmentIndex, targetPath);

        // This roll consumed any pre-created target; the next one creates a new segment. Cleared while the triggering frame is still
        // tracked, so append admission never counts this roll as free after the frame left the pending set.
        _roll.SetRollTargetCounted(false);

        _roll.SetPendingRollTargetSegmentIndex(targetSegmentIndex);
        _roll.SetSegmentRollInFlight(true);
        _owner.Host.PublishRoll(_roll.PendingRollTargetSegmentIndex);
    }

    /// <summary>Releases and acknowledges an append, claiming its resources unless the batch already owns them.</summary>
    /// <param name="item">The completed append work item.</param>
    /// <param name="ownedEntry">The entry already claimed by batch removal, or null for individual removal.</param>
    private void CompleteJournalWorkItem(JournalWorkItem item, PendingAppendEntry? ownedEntry = null)
    {
        var entry = ownedEntry;
        if (entry == null)
            _ = _owner.Host.PendingAppends.Untrack(item, out entry);
        if (entry != null)
            ReleaseQueuedAppendResources(entry);

        _ = item.Ack?.TrySetResult();
    }

    private void CompleteSegmentRollOnJournalThread()
    {
        _roll.SetCurrentSegmentIndex(_roll.PendingRollTargetSegmentIndex);
        var segmentPath = JournalReadPath.BuildSegmentPath(_owner.Options.DataDir, _roll.CurrentSegmentIndex);
        _roll.SetActiveSegmentPath(segmentPath);

        // The target was created durably before the roll manifest was published
        // (BeginSegmentRollOnJournalThread), so only open it here: never truncate it and never
        // rewrite an existing header.
        _owner.SegmentWriter.OpenSegment(segmentPath, true);
        if (_owner.SegmentWriter.Length == 0)
        {
            // Defensive: a headerless target (not expected with atomic pre-create). The empty file was
            // already counted, so only its new header bytes enter the total.
            Span<byte> header = stackalloc byte[JournalFraming.FileHeaderSize];
            JournalFraming.WriteFileHeader(header);
            _owner.SegmentWriter.Write(header, 0);
            _owner.SegmentWriter.FlushToDisk();
            _owner.AddJournalTotalBytes(JournalFraming.FileHeaderSize);
        }

        _owner.SetActiveSegmentWrittenBytes(_owner.SegmentWriter.Length);
        _owner.SetDirty(false);
        _roll.SetSegmentRollInFlight(false);
    }

    private void CompleteWriteBatch(int spanLength, long offset, bool notifyGroupCommit)
    {
        _owner.SetActiveSegmentWrittenBytes(offset + spanLength);
        _owner.AddJournalTotalBytes(spanLength);
        _owner.SetDirty(true);

        // Written-byte accounting precedes removal, so admission never sees pending bytes disappear before written bytes appear.
        _owner.Host.PendingAppends.UntrackBatch(_owner.WriteBatch.PendingAppends, _completedAppends);
        try
        {
            for (var i = 0; i < _completedAppends.Count; i++)
            {
                var entry = _completedAppends[i];
                CompleteJournalWorkItem(entry.Item, entry);
            }
        }
        finally
        {
            _completedAppends.Clear();
        }

        _owner.WriteBatch.Clear();

        if (notifyGroupCommit && _owner.Options.IsJournalGroupCommitEnabled)
            _owner.GroupCommit?.DrainDueBatchesOnJournalThread();
    }

    private void EnsureSegmentOpen()
    {
        // _activeSegmentWrittenBytes is authoritative: the journal thread is the sole writer and
        // advances it after every Write. No per-call stat/lseek of the writer length is needed.
        if (_roll.ActiveSegmentPath != null)
            return;

        var segmentPath = JournalReadPath.BuildSegmentPath(_owner.Options.DataDir, _roll.CurrentSegmentIndex);
        _roll.SetActiveSegmentPath(segmentPath);
        var append = File.Exists(segmentPath);
        _owner.SegmentWriter.OpenSegment(segmentPath, append);

        // A segment created here has its directory entry made durable before any record relies on it.
        if (!append)
            FileEx.FlushDirectoryEntry(segmentPath);

        if (_owner.SegmentWriter.Length == 0)
        {
            Span<byte> header = stackalloc byte[JournalFraming.FileHeaderSize];
            JournalFraming.WriteFileHeader(header);
            _owner.SegmentWriter.Write(header, 0);

            // Mirror CompleteSegmentRollOnJournalThread: header bytes must enter JournalTotalBytes so
            // EnsureAppendCapacityOrThrow / UsedBytes see the same on-disk size as ActiveSegmentWrittenBytes.
            _owner.AddJournalTotalBytes(JournalFraming.FileHeaderSize);
            if (!append)
                _roll.IncrementJournalSegmentCount();
        }

        // Cleared only after a created segment was counted: append admission reads this flag before the segment count.
        _owner.SetOpenCreatesSegment(false);
        _owner.SetActiveSegmentWrittenBytes(_owner.SegmentWriter.Length);
    }

    private void FailAppendWorkItem(JournalWorkItem item, Exception error)
    {
        if (_owner.Host.PendingAppends.Untrack(item, out var entry) && entry != null)
            ReleaseQueuedAppendResources(entry);
        _ = item.Ack?.TrySetException(error);
    }

    private long GetEffectiveJournalTotalBytes() => _owner.JournalTotalBytes + _owner.WriteBatch.StagedByteLength;

    private void ProcessAppend(JournalWorkItem item)
    {
        // Admitted before a failure drain that already faulted it; failing again is idempotent.
        if (RejectAbandonedAppend(item))
            return;

        try
        {
            WriteAppendFrame(item);
        }
        catch (JournalCapacityExceededException ex)
        {
            FailAppendWorkItem(item, ex);

            // Same backstop as TryAcceptAppendIntoBatch: an ack-less capacity rejection fails the pipeline, never drops the frame.
            if (item.Ack == null)
                throw new InvalidOperationException(AcklessCapacityRejectionMessage, ex);

            return;
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException)
        {
            // Latched before the ack faults, so a producer that observes the fault already sees the failed pipeline.
            _owner.Host.FailPipeline(ex);
            FailAppendWorkItem(item, ex);
            throw;
        }

        // The write ack means the frame is written, not durable (durability is awaited separately through the group commit). It completes
        // before the due-batch drain, as in FlushWriteBatch: a failing group flush must not leave this untracked ack pending forever.
        CompleteJournalWorkItem(item);

        if (_owner.Options.IsJournalGroupCommitEnabled)
            _owner.GroupCommit?.DrainDueBatchesOnJournalThread();
    }

    private bool RejectAbandonedAppend(JournalWorkItem item)
    {
        var registry = _owner.Host.PendingAppends;
        if (!registry.IsAbandoned(item))
            return false;

        // Staging gate: after a failure drain, nothing new may enter the batch. The drain already faulted the item; failing it again here is idempotent.
        FailAppendWorkItem(item, registry.Failure ?? new InvalidOperationException("journal I/O thread failed."));
        return true;
    }

    private void ReleaseQueuedAppendResources(PendingAppendEntry entry)
    {
        var frameBytes = entry.FrameBytes;
        try
        {
            _owner.Host.DecrementQueuedAppends();
        }
        finally
        {
            PayloadBuffer.Release(frameBytes);
        }
    }

    private bool ShouldRollSegmentForAppend(int incomingFrameBytes) =>
        _owner.Policy.ShouldRollSegment(_owner.ActiveSegmentWrittenBytes + _owner.WriteBatch.StagedByteLength, incomingFrameBytes);

    private void TruncateActiveSegmentAfterFailedFrame(long frameStart)
    {
        _owner.SegmentWriter.Truncate(frameStart);
        _owner.SegmentWriter.FlushToDisk();
        _owner.SetActiveSegmentWrittenBytes(frameStart);
        _owner.SetDirty(frameStart > 0);
    }

    private void WriteAppendFrame(JournalWorkItem item)
    {
        // Same guard as TryAcceptAppendIntoBatch: no roll can make such a frame fit, so it is a capacity rejection, not a roll request.
        _owner.Policy.EnsureFitsEmptySegmentOrThrow(item.FrameLength);
        EnsureSegmentOpen();
        var needsRoll = ShouldRollSegmentForAppend(item.FrameLength);
        var requiredBytes = needsRoll ? item.FrameLength + JournalFraming.FileHeaderSize : item.FrameLength;
        _owner.Policy.EnsureAppendCapacityOrThrow(GetEffectiveJournalTotalBytes(), requiredBytes);
        if (needsRoll)
            throw new InvalidOperationException("append requires a segment roll; use the journal thread deferral path.");
        var offset = _owner.ActiveSegmentWrittenBytes;
        try
        {
            WriteFrame(item, offset);
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or UnauthorizedAccessException)
        {
            TruncateActiveSegmentAfterFailedFrame(offset);
            throw;
        }

        _owner.SetActiveSegmentWrittenBytes(offset + item.FrameLength);
        _owner.AddJournalTotalBytes(item.FrameLength);
        _owner.SetDirty(true);
    }

    private void WriteBatchSpan(ReadOnlySpan<byte> span, long offset)
    {
        try
        {
            _owner.SegmentWriter.Write(span, offset);
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException or UnauthorizedAccessException)
        {
            TruncateActiveSegmentAfterFailedFrame(offset);
            throw;
        }
    }

    private void WriteFrame(JournalWorkItem item, long offset)
    {
        var buffer = ThrowHelper.Required(item.FrameBytes, "Append work item is missing frame bytes.");
        var writer = _owner.SegmentWriter;
        if (item.ValueTail.IsEmpty)
        {
            writer.Write(buffer.AsSpan(0, item.FrameLength), offset);
            return;
        }

        var tail = item.ValueTail.Span;
        var prefixLength = item.FrameLength - tail.Length - JournalFrameEnvelope.FooterSize;
        writer.Write(buffer.AsSpan(0, prefixLength), offset);
        writer.Write(tail, offset + prefixLength);
        writer.Write(buffer.AsSpan(prefixLength, JournalFrameEnvelope.FooterSize), offset + prefixLength + tail.Length);
    }

    /// <summary>
    /// Durably provisions the next journal segment before its roll manifest is published, so a crash can
    /// never leave the manifest ahead of the last available segment. All members run on the
    /// dedicated <c language="csharp">squirix-journal-io</c> thread.
    /// </summary>
    [Immutable]
    private sealed class JournalRollTargetProvisioner
    {
        private readonly IJournalEventLoopState _owner;
        private readonly IJournalEventLoopRollState _roll;

        internal JournalRollTargetProvisioner(IJournalEventLoopState owner, IJournalEventLoopRollState roll)
        {
            _owner = owner;
            _roll = roll;
        }

        /// <summary>Builds the roll target path for the segment following the current one.</summary>
        /// <returns>Absolute path of the roll target segment file.</returns>
        internal string BuildRollTargetPath() => JournalReadPath.BuildSegmentPath(_owner.Options.DataDir, _roll.CurrentSegmentIndex + 1);

        /// <summary>Computes the header bytes a pending roll is about to add for an appended capacity check.</summary>
        /// <param name="needsRoll">Whether the appending requires a segment roll.</param>
        /// <param name="len">Current length of the roll target segment file, when a roll is pending.</param>
        /// <returns>Full header for a new target, replacement delta for a torn or empty one, zero otherwise.</returns>
        internal int GetAppendHeaderDelta(bool needsRoll, out long? len)
        {
            len = null;
            if (!needsRoll)
                return 0;

            // Reserve exactly the header bytes the roll is about to add, mirroring
            // PrepareRollTargetSegment: full header for a new target, replacement delta for a
            // torn/empty one, none for a usable target.
            len = GetRollTargetExistingLength();
            return len switch
            {
                null => JournalFraming.FileHeaderSize,
                _ => len.Value < JournalFraming.FileHeaderSize ? JournalFraming.FileHeaderSize - Convert.ToInt32(len.Value) : 0,
            };
        }

        /// <summary>Ensures the roll target segment exists durably, publishing it under a name that must not exist when needed.</summary>
        /// <param name="targetSegmentIndex">One-based index of the roll target segment.</param>
        /// <param name="targetPath">Absolute path of the roll target segment file.</param>
        /// <remarks>
        /// A valid header or a longer file is reused. A torn or invalid leftover proven to hold no frame (stat succeeded, at most a header, not a usable header) is deleted first.
        /// Only a target whose stat failed makes the publish fail.
        /// </remarks>
        internal void PrepareRollTargetSegment(int targetSegmentIndex, string targetPath)
        {
            // A valid pre-created target (crash after a previous pre-creation, before its manifest publication)
            // is reused as-is: startup stats already counted it, and replacing it would needlessly churn
            // the disk.
            if (HasUsableRollTargetHeader(targetPath))
                return;

            // Same probe as GetRollTargetExistingLength (targetPath is BuildRollTargetPath()):
            // a missing file counts as new, a deleted leftover counts by its delta.
            var preExistingLength = GetRollTargetExistingLength();

            PublishRollTargetHeader(targetSegmentIndex, targetPath, preExistingLength);

            if (preExistingLength == null)
            {
                _owner.AddJournalTotalBytes(JournalFraming.FileHeaderSize);
                _roll.IncrementJournalSegmentCount();
            }
            else
            {
                // Replaced a torn or empty leftover: the file itself was already counted, only its byte
                // delta is new.
                _owner.AddJournalTotalBytes(JournalFraming.FileHeaderSize - preExistingLength.Value);
            }
        }

        private static bool HasUsableRollTargetHeader(string targetPath)
        {
            long length;
            try
            {
                if (!File.Exists(targetPath))
                    return false;

                length = new FileInfo(targetPath).Length;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return false;
            }

            // A longer file already holds content: never replace it here, reuse as-is. Startup refuses a layout
            // where a segment above the manifest journal holds frames, so this is unreachable on a validated
            // data directory; this check only keeps a roll from discarding frames it did not write.
            if (length > JournalFraming.FileHeaderSize)
                return true;

            if (length != JournalFraming.FileHeaderSize)
                return false;

            try
            {
                using var handle = File.OpenHandle(targetPath, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete, FileOptions.SequentialScan);
                JournalFraming.ReadAndValidateSegmentHeader(handle, 0);
                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException)
            {
                return false;
            }
        }

        private static void WriteRollTargetHeaderFile(string tmpPath)
        {
            using var writer = JournalSegmentWriterFactory.Create();
            writer.OpenSegment(tmpPath, false);
            Span<byte> header = stackalloc byte[JournalFraming.FileHeaderSize];
            JournalFraming.WriteFileHeader(header);
            writer.Write(header, 0);
            writer.FlushToDisk();
        }

        /// <summary>Gets the current length of the roll target segment file.</summary>
        /// <returns>File length in bytes, or <see langword="null" /> when the target does not exist or cannot be stated.</returns>
        private long? GetRollTargetExistingLength()
        {
            try
            {
                var targetPath = BuildRollTargetPath();
                return !File.Exists(targetPath) ? null : new FileInfo(targetPath).Length;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return null;
            }
        }

        private void PublishRollTargetHeader(int targetSegmentIndex, string targetPath, long? preExistingLength)
        {
            // Stage the header under a temp name and publish it with a no-overwrite move: a crash must never leave a
            // partially written header under the final segment name, because a 1..FileHeaderSize-1 byte
            // trailing segment fails recovery replay. The temp suffix keeps it invisible to enumeration.
            // The active writer is deliberately untouched here; it stays on the old segment until the
            // manifest publication succeeds, so a failed roll leaves the writer, path, and offsets consistent.
            var tmpPath = JournalReadPath.BuildRollTempPath(_owner.Options.DataDir, targetSegmentIndex);
            WriteRollTargetHeaderFile(tmpPath);

            // Frames start at FileHeaderSize, so a leftover of at most a header holds no record, and the journal
            // thread is the only segment writer, so it cannot grow before the delete. An unstatable leftover is
            // not deleted: the move refuses it and the roll fails.
            if (preExistingLength is <= JournalFraming.FileHeaderSize)
                File.Delete(targetPath);

            _ = FileEx.PublishFile(tmpPath, targetPath, TimeProvider.System);
        }
    }
}
