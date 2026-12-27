using System;

namespace Squirix.Server.Acorin.Staging;

/// <summary>Diagnostic events for the Acorin cache engine.</summary>
internal static class ScratchDiagnostics
{
    private static readonly DiagnosticCode ScratchUnavailableAtStartupEvent = new(6001, nameof(ScratchUnavailableAtStartup));
    private static readonly DiagnosticCode ScratchDirectoryCleanupDeferredEvent = new(6002, nameof(ScratchDirectoryCleanupDeferred));
    private static readonly DiagnosticCode ScratchLeaseDeleteFailedEvent = new(6003, nameof(ScratchLeaseDeleteFailed));
    private static readonly DiagnosticCode ScratchSegmentCloseFailedEvent = new(6004, nameof(ScratchSegmentCloseFailed));
    private static readonly DiagnosticCode ScratchRecordRetirementDeferredEvent = new(6005, nameof(ScratchRecordRetirementDeferred));
    private static readonly DiagnosticCode ScratchRetirementsDeferredEvent = new(6006, nameof(ScratchRetirementsDeferred));
    private static readonly DiagnosticCode ScratchCompactionDeferredEvent = new(6007, nameof(ScratchCompactionDeferred));
    private static readonly DiagnosticCode ScratchCompactionFailedEvent = new(6008, nameof(ScratchCompactionFailed));
    private static readonly DiagnosticCode BackingFileDeletionDeferredEvent = new(6009, nameof(BackingFileDeletionDeferred));

    internal static void BackingFileDeletionDeferred(IDiagnosticSink logger, string path) => Write(
        logger,
        DiagnosticSeverity.Warning,
        BackingFileDeletionDeferredEvent,
        $"Acorin deferred deletion of retired backing file '{path}'",
        null);

    internal static void ScratchCompactionDeferred(IDiagnosticSink logger, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Warning,
        ScratchCompactionDeferredEvent,
        "Acorin deferred scratch compaction",
        exception);

    internal static void ScratchCompactionFailed(IDiagnosticSink logger, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Error,
        ScratchCompactionFailedEvent,
        "Acorin scratch compaction failed",
        exception);

    internal static void ScratchDirectoryCleanupDeferred(IDiagnosticSink logger, string path, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Warning,
        ScratchDirectoryCleanupDeferredEvent,
        $"Acorin deferred cleanup of scratch directory '{path}'",
        exception);

    internal static void ScratchLeaseDeleteFailed(IDiagnosticSink logger, string path, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Warning,
        ScratchLeaseDeleteFailedEvent,
        $"Acorin could not remove the scratch lease for '{path}'",
        exception);

    internal static void ScratchRecordRetirementDeferred(IDiagnosticSink logger, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Warning,
        ScratchRecordRetirementDeferredEvent,
        "Acorin deferred retirement of a scratch record",
        exception);

    internal static void ScratchRetirementsDeferred(IDiagnosticSink logger, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Warning,
        ScratchRetirementsDeferredEvent,
        "Acorin deferred retirement of scratch records",
        exception);

    internal static void ScratchSegmentCloseFailed(IDiagnosticSink logger, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Error,
        ScratchSegmentCloseFailedEvent,
        "Acorin could not close a scratch segment after a failed open",
        exception);

    internal static void ScratchUnavailableAtStartup(IDiagnosticSink logger, Exception exception) => Write(
        logger,
        DiagnosticSeverity.Warning,
        ScratchUnavailableAtStartupEvent,
        "Acorin scratch storage is unavailable at startup; using resident storage",
        exception);

    private static void Write(IDiagnosticSink logger, DiagnosticSeverity level, DiagnosticCode eventId, string message, Exception? exception)
    {
        if (logger.IsEnabled(level))
            logger.Log(level, eventId, message, exception);
    }
}
