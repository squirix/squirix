using System;

namespace Squirix.Server.Acorin;

/// <summary>Diagnostic events for the Acorin cache engine.</summary>
internal static class EngineLog
{
    private static readonly EngineLogEventId ScratchUnavailableAtStartupEvent = new(6001, nameof(ScratchUnavailableAtStartup));
    private static readonly EngineLogEventId ScratchDirectoryCleanupDeferredEvent = new(6002, nameof(ScratchDirectoryCleanupDeferred));
    private static readonly EngineLogEventId ScratchLeaseDeleteFailedEvent = new(6003, nameof(ScratchLeaseDeleteFailed));
    private static readonly EngineLogEventId ScratchSegmentCloseFailedEvent = new(6004, nameof(ScratchSegmentCloseFailed));
    private static readonly EngineLogEventId ScratchRecordRetirementDeferredEvent = new(6005, nameof(ScratchRecordRetirementDeferred));
    private static readonly EngineLogEventId ScratchRetirementsDeferredEvent = new(6006, nameof(ScratchRetirementsDeferred));
    private static readonly EngineLogEventId ScratchCompactionDeferredEvent = new(6007, nameof(ScratchCompactionDeferred));
    private static readonly EngineLogEventId ScratchCompactionFailedEvent = new(6008, nameof(ScratchCompactionFailed));
    private static readonly EngineLogEventId BackingFileDeletionDeferredEvent = new(6009, nameof(BackingFileDeletionDeferred));

    internal static void ScratchUnavailableAtStartup(IEngineLogger logger, Exception exception) =>
        Write(logger, EngineLogLevel.Warning, ScratchUnavailableAtStartupEvent, "Acorin scratch storage is unavailable at startup; using resident storage", exception);

    internal static void ScratchDirectoryCleanupDeferred(IEngineLogger logger, string path, Exception exception) =>
        Write(logger, EngineLogLevel.Warning, ScratchDirectoryCleanupDeferredEvent, $"Acorin deferred cleanup of scratch directory '{path}'", exception);

    internal static void ScratchLeaseDeleteFailed(IEngineLogger logger, string path, Exception exception) =>
        Write(logger, EngineLogLevel.Warning, ScratchLeaseDeleteFailedEvent, $"Acorin could not remove the scratch lease for '{path}'", exception);

    internal static void ScratchSegmentCloseFailed(IEngineLogger logger, Exception exception) =>
        Write(logger, EngineLogLevel.Error, ScratchSegmentCloseFailedEvent, "Acorin could not close a scratch segment after a failed open", exception);

    internal static void ScratchRecordRetirementDeferred(IEngineLogger logger, Exception exception) =>
        Write(logger, EngineLogLevel.Warning, ScratchRecordRetirementDeferredEvent, "Acorin deferred retirement of a scratch record", exception);

    internal static void ScratchRetirementsDeferred(IEngineLogger logger, Exception exception) =>
        Write(logger, EngineLogLevel.Warning, ScratchRetirementsDeferredEvent, "Acorin deferred retirement of scratch records", exception);

    internal static void ScratchCompactionDeferred(IEngineLogger logger, Exception exception) =>
        Write(logger, EngineLogLevel.Warning, ScratchCompactionDeferredEvent, "Acorin deferred scratch compaction", exception);

    internal static void ScratchCompactionFailed(IEngineLogger logger, Exception exception) =>
        Write(logger, EngineLogLevel.Error, ScratchCompactionFailedEvent, "Acorin scratch compaction failed", exception);

    internal static void BackingFileDeletionDeferred(IEngineLogger logger, string path) =>
        Write(logger, EngineLogLevel.Warning, BackingFileDeletionDeferredEvent, $"Acorin deferred deletion of retired backing file '{path}'", null);

    private static void Write(IEngineLogger logger, EngineLogLevel level, EngineLogEventId eventId, string message, Exception? exception)
    {
        if (logger.IsEnabled(level))
            logger.Log(level, eventId, message, exception);
    }
}
