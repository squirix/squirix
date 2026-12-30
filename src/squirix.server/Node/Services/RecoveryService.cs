using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>
/// Replays the journal into the local in-memory cache on startup.
/// Every cache-entry frame is a put of the whole resulting entry or a remove, so the state of a key is the state of its last frame; an entry
/// whose final deadline has passed is dropped, and never resurrected after restart, unless expiry is left to committed records.
/// Restores exact CLR value types using the binary cache-entry codec.
/// </summary>
/// <typeparam name="T">The value type of the target cache. The server restores <see cref="StoredValue" /> entries.</typeparam>
internal sealed class RecoveryService<T> : INodeService
{
    private readonly INodeLifetime? _applicationLifetime;
    private readonly AsyncManualResetEvent _asyncManualResetEvent;
    private readonly CacheExpiryAuthority _expiry;
    private readonly ICacheRecovery<T> _localCache;
    private readonly IServerLogger<RecoveryService<T>> _log;
    private readonly Ledger _manifestStore;
    private readonly PersistenceOptions _opt;
    private readonly RecoveryOptions _options;
    private readonly ISnapshotReader _snapshotReader;
    private readonly TimeProvider _timeProvider;
    private Task? _replayTask;

    internal RecoveryService(RecoveryOptions options, IServerLogger<RecoveryService<T>> log, RecoveryDependencies<T> deps, INodeLifetime? applicationLifetime = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(log);
        _options = options;
        _log = log;
        ArgumentNullException.ThrowIfNull(deps);
        _opt = deps.Persistence;
        _manifestStore = deps.Ledger;
        _localCache = deps.Cache;
        _asyncManualResetEvent = deps.AsyncManualResetEvent;
        _snapshotReader = deps.SnapshotReader;
        _timeProvider = deps.TimeProvider;
        _expiry = deps.Expiry;
        _applicationLifetime = applicationLifetime;
    }

    internal WalRecovery? Wal { get; init; }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _ = await _manifestStore.ReadCurrentOrDefaultAsync(cancellationToken).ConfigureAwait(false);

        if (_options.BlockOnStart)
        {
            await ReplayAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        // Do not pass the StartAsync token into background replay: Host.StartAsync links it to a
        // CTS that is disposed (and cancelled) when startup completes, which would abort recovery.
        var stopping = _applicationLifetime?.ApplicationStopping ?? CancellationToken.None;
        _replayTask = ReplayInBackgroundAsync(stopping);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_replayTask == null)
            return;

        try
        {
            // The replay task is owned by this hosted service and is awaited during shutdown.
            // ApplicationStopping is signaled before hosted-service StopAsync, which cancels replay.
            await _replayTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Replay handles its own shutdown cancellation, so only the stop budget can end this wait early.
            DiagnosticsLog.RecoveryReplayStopTimedOut(_log);
        }
    }

    private static InvalidOperationException CreateJournalDecodeFailure() => new("journal replay failed: undecodable entry payload.");

    private static InvalidDataException CreateJournalReplayBoundaryFailure() => new("journal recovery cannot determine a valid replay start.");

    private static int DetermineJournalOnlyReplayStart(State manifest, int firstAvailableSegment, int lastAvailableSegment)
    {
        var manifestCurrentJournal = NormalizeSegmentIndex(manifest.CurrentJournal);
        var missingInitialSegment = firstAvailableSegment == 0 && manifestCurrentJournal != 1;
        var journalGapDetected = firstAvailableSegment > 0 && lastAvailableSegment < manifestCurrentJournal;
        var isHistoryIntact = !missingInitialSegment && !journalGapDetected;
        var hasAvailableSegments = firstAvailableSegment > 0;
        return (isHistoryIntact, hasAvailableSegments) switch
        {
            (true, true) => firstAvailableSegment,
            (true, false) => 1,
            (false, _) => throw CreateJournalReplayBoundaryFailure(),
        };
    }

    private static int NormalizeSegmentIndex(int segmentIndex) => segmentIndex > 0 ? segmentIndex : 1;

    private async Task ApplyJournalRecordAsync(JournalRecord record, byte[]? ownedFrame, CancellationToken cancellationToken)
    {
        switch (record.Operation)
        {
            case JournalOperationKind.Put:
                var key = record.Key;
                var putEntryBytes = record.PutEntryBytes;
                if (!JournalEntryPayload.TryDecode<T>(putEntryBytes.Span, out var entry, out var bytesRead, ownedFrame))
                    throw CreateJournalDecodeFailure();

                if (record.EvictedKey is { } evictedKey)
                {
                    _ = await _localCache.RemoveRecoveryAsync(key with { Key = evictedKey }, cancellationToken).ConfigureAwait(false);
                    if (string.Equals(evictedKey, key.Key, StringComparison.Ordinal))
                        break;
                }

                if (_expiry == CacheExpiryAuthority.LocalClock && JournalEntryExpirationMaterializer.IsExpiredForRecovery(
                        entry!.ExpiresUtc,
                        entry.Expiration,
                        record.UnixMs,
                        _timeProvider.GetUtcNow().UtcDateTime))
                {
                    // The expired put supersedes the earlier value of the key, as the snapshot capture drops it.
                    _ = await _localCache.RemoveRecoveryAsync(key, cancellationToken).ConfigureAwait(false);
                    break;
                }

                // The frame length describes the entry only as it was written: a rewritten legacy relative expiration changes it, and bytes past the entry are not part of it.
                var recovered = JournalEntryExpirationMaterializer.ForRecoveryInsert(entry!, record.UnixMs);
                int? frameLength = ReferenceEquals(recovered, entry) && bytesRead == putEntryBytes.Length ? bytesRead : null;
                await _localCache.InsertRecoveryAsync(key, recovered, cancellationToken, frameLength).ConfigureAwait(false);
                break;

            case JournalOperationKind.Remove:
                _ = await _localCache.RemoveRecoveryAsync(record.Key, cancellationToken).ConfigureAwait(false);
                break;

            case JournalOperationKind.IdempotencyOutcome:
            case JournalOperationKind.IdempotencyStarted:
                break;

            case JournalOperationKind.AwaitDurabilityCommit:
            case JournalOperationKind.WaitForStartup:
            case JournalOperationKind.SnapshotCut:
            case JournalOperationKind.UnderSnapshotBarrier:
            default:
                throw new ArgumentOutOfRangeException(nameof(record), "Unsupported journal op.");
        }
    }

    private async Task ApplySnapshotEntriesAsync(LoadResult<T> snapshot, CancellationToken cancellationToken)
    {
        for (var i = 0; i < snapshot.Entries.Count; i++)
        {
            var (k, entry) = snapshot.Entries[i];
            await _localCache.InsertRecoveryAsync(k, entry, cancellationToken, snapshot.EncodedLengths[i]).ConfigureAwait(false);
        }
    }

    private void HandleSnapshotLoadFailure(ReplayContext context, string snapshotPath, out int fromSegment, out ulong lastAppliedSeq)
    {
        RecoveryLog.RecoveryFailedToLoadSnapshot(_log, snapshotPath);
        RequireFullJournalReplayRange(context.ManifestCurrentJournal);
        fromSegment = context.FirstJournalSegmentOrDefault;
        lastAppliedSeq = 0;
    }

    private async Task<ReplayContext> LoadReplayContextAsync(CancellationToken cancellationToken)
    {
        var manifest = await _manifestStore.ReadCurrentOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        var snapRef = manifest.LastSnapshot;
        var manifestCurrentJournal = NormalizeSegmentIndex(manifest.CurrentJournal);
        var (firstAvailableSegment, lastAvailableSegment) = JournalReader.GetSegmentRange(_opt.DataDir);
        var firstJournalSegmentOrDefault = firstAvailableSegment > 0 ? firstAvailableSegment : 1;
        var lastAppliedSeq = snapRef?.LastAppliedSequence ?? 0UL;
        var fromSegment = snapRef == null ? DetermineJournalOnlyReplayStart(manifest, firstAvailableSegment, lastAvailableSegment) : firstJournalSegmentOrDefault;

        return new ReplayContext(snapRef, manifestCurrentJournal, firstAvailableSegment, firstJournalSegmentOrDefault, fromSegment, lastAppliedSeq);
    }

    private void LogReplayBoundary(ReplayContext context, int fromSegment) => RecoveryLog.RecoveryReplayBoundary(
        _log,
        context.SnapshotReference != null,
        context.ManifestCurrentJournal,
        context.FirstAvailableSegment,
        fromSegment);

    private async Task ReplayAsync(CancellationToken cancellationToken)
    {
        try
        {
            // The gate starts unset (not ready). Replaying recovery keeps it unset until completion,
            // then the Set() below opens it so the node begins serving durable writes.
            var context = await LoadReplayContextAsync(cancellationToken).ConfigureAwait(false);
            var replayState = await RestoreSnapshotIfPresentAsync(context, cancellationToken).ConfigureAwait(false);
            LogReplayBoundary(context, replayState.FromSegment);
            await ReplayJournalSegmentsAsync(replayState.FromSegment, replayState.LastAppliedSequence, cancellationToken).ConfigureAwait(false);

            RecoveryLog.RecoveryComplete(_log, replayState.FromSegment, replayState.LastAppliedSequence);

            // Covered segments a crash left behind stop counting against the journal quota. Only a snapshot that loaded may let them go:
            // when it did not, they are the only copy of its state.
            if (replayState.SnapshotLoaded && context.SnapshotReference is { ReplayFromJournalSegment: > 1 })
                await _manifestStore.RepublishForRetentionAsync(cancellationToken).ConfigureAwait(false);

            // Recovery done: open the readiness gate. A failed replay throws before reaching this line,
            // leaving the node not-ready (writes stay gated) until the host fails fast on the exception.
            _asyncManualResetEvent.Set();
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException or InvalidOperationException)
        {
            RecoveryLog.JournalRecoveryFailed(_log, ex);
            throw;
        }
    }

    private async Task ReplayInBackgroundAsync(CancellationToken cancellationToken)
    {
        try
        {
            await ReplayAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            DiagnosticsLog.RecoveryReplayInterrupted(_log);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException or InvalidOperationException)
        {
            _applicationLifetime?.StopApplication();
        }
    }

    private async Task ReplayJournalSegmentsAsync(int fromSegment, ulong lastAppliedSeq, CancellationToken cancellationToken)
    {
        if (Wal != null)
        {
            var plan = Wal;
            if (lastAppliedSeq != plan.Cut)
            {
                // A rejected snapshot can only fall back to a complete history from sequence one.
                var full = new State { CurrentJournal = plan.Current, NextSequence = plan.NextSequence };
                plan = WalRecovery.Prepare(_opt.DataDir, full, [], cancellationToken);
                if (plan.NextSequence != Wal.NextSequence || plan.Used != Wal.Used)
                    throw CreateJournalReplayBoundaryFailure();
            }

            foreach (var record in plan.Replay(cancellationToken))
                await ApplyJournalRecordAsync(record, null, cancellationToken).ConfigureAwait(false);

            return;
        }

        using var records = JournalReadPath.ReadAll(_opt.DataDir, fromSegment, cancellationToken);
        while (records.MoveNext())
        {
            var record = records.Current;
            if (record.Sequence <= lastAppliedSeq)
                continue;

            var ownedFrame = typeof(T) == typeof(StoredValue) && record.Operation == JournalOperationKind.Put ? records.DetachEntryBuffer() : null;
            await ApplyJournalRecordAsync(record, ownedFrame, cancellationToken).ConfigureAwait(false);
        }
    }

    private void RequireFullJournalReplayRange(int manifestCurrentJournal)
    {
        var (firstAvailableSegment, lastAvailableSegment) = JournalReader.GetSegmentRange(_opt.DataDir);
        if (firstAvailableSegment > 1 || (lastAvailableSegment > 0 && lastAvailableSegment < manifestCurrentJournal))
            throw CreateJournalReplayBoundaryFailure();
    }

    private async Task<ReplayState> RestoreSnapshotIfPresentAsync(ReplayContext context, CancellationToken cancellationToken)
    {
        var fromSegment = context.FromSegment;
        var lastAppliedSeq = context.LastAppliedSequence;
        var snapshotReference = context.SnapshotReference;

        if (snapshotReference == null)
            return new ReplayState(fromSegment, lastAppliedSeq);

        var snapshotPath = SnapshotFileName.BuildPath(_opt.DataDir, snapshotReference.Index);
        if (File.Exists(snapshotPath))
        {
            LoadResult<T>? snapshot = null;
            try
            {
                // Under committed records nothing expired is skipped: only a committed record removes an entry.
                DateTime? expiredAsOf = _expiry == CacheExpiryAuthority.LocalClock ? _timeProvider.GetUtcNow().UtcDateTime : null;
                snapshot = await _snapshotReader.LoadStrictAsync<T>(snapshotPath, expiredAsOf, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is (IOException or InvalidDataException or InvalidOperationException or UnauthorizedAccessException)
                                           and not UnsupportedSnapshotVersionException)
            {
                HandleSnapshotLoadFailure(context, snapshotPath, out fromSegment, out lastAppliedSeq);
            }

            if (snapshot == null)
                return new ReplayState(fromSegment, lastAppliedSeq);

            await ApplySnapshotEntriesAsync(snapshot, cancellationToken).ConfigureAwait(false);
            fromSegment = snapshotReference.ReplayFromJournalSegment > 0 ? snapshotReference.ReplayFromJournalSegment : 1;
            RecoveryLog.RecoveryLoadedSnapshot(_log, snapshotReference.Index, lastAppliedSeq);
            return new ReplayState(fromSegment, lastAppliedSeq, true);
        }

        HandleSnapshotLoadFailure(context, snapshotPath, out fromSegment, out lastAppliedSeq);
        return new ReplayState(fromSegment, lastAppliedSeq);
    }

    [Immutable]
    private sealed record ReplayContext(
        SnapshotRef? SnapshotReference,
        int ManifestCurrentJournal,
        int FirstAvailableSegment,
        int FirstJournalSegmentOrDefault,
        int FromSegment,
        ulong LastAppliedSequence);

    [Immutable]
    private sealed record ReplayState(int FromSegment, ulong LastAppliedSequence, bool SnapshotLoaded = false);
}
