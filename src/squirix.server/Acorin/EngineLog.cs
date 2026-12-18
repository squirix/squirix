using System;
using Squirix.Server.Logging;

namespace Squirix.Server.Acorin;

/// <summary>Diagnostic events for the Acorin cache engine.</summary>
internal static class EngineLog
{
    internal static void ScratchUnavailableAtStartup(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.ScratchUnavailableAtStartupEvent.Write(logger, ServerLogLevel.Warning, exception, ValueTuple.Create());
    }

    internal static void ScratchDirectoryCleanupDeferred(IServerLogger logger, string path, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.ScratchDirectoryCleanupDeferredEvent.Write(logger, ServerLogLevel.Warning, exception, ValueTuple.Create(path));
    }

    internal static void ScratchLeaseDeleteFailed(IServerLogger logger, string path, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.ScratchLeaseDeleteFailedEvent.Write(logger, ServerLogLevel.Warning, exception, ValueTuple.Create(path));
    }

    internal static void ScratchSegmentCloseFailed(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Error))
            Events.ScratchSegmentCloseFailedEvent.Write(logger, ServerLogLevel.Error, exception, ValueTuple.Create());
    }

    internal static void ScratchRecordRetirementDeferred(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.ScratchRecordRetirementDeferredEvent.Write(logger, ServerLogLevel.Warning, exception, ValueTuple.Create());
    }

    internal static void ScratchRetirementsDeferred(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.ScratchRetirementsDeferredEvent.Write(logger, ServerLogLevel.Warning, exception, ValueTuple.Create());
    }

    internal static void ScratchCompactionDeferred(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.ScratchCompactionDeferredEvent.Write(logger, ServerLogLevel.Warning, exception, ValueTuple.Create());
    }

    internal static void ScratchCompactionFailed(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Error))
            Events.ScratchCompactionFailedEvent.Write(logger, ServerLogLevel.Error, exception, ValueTuple.Create());
    }

    internal static void BackingFileDeletionDeferred(IServerLogger logger, string path)
    {
        if (logger.IsEnabled(ServerLogLevel.Warning))
            Events.BackingFileDeletionDeferredEvent.Write(logger, ServerLogLevel.Warning, null, ValueTuple.Create(path));
    }

    private static class Events
    {
        internal static readonly LogEvent ScratchUnavailableAtStartupEvent = new(
            6001,
            nameof(ScratchUnavailableAtStartup),
            "Acorin scratch storage is unavailable at startup; using resident storage");

        internal static readonly LogEvent ScratchDirectoryCleanupDeferredEvent = new(
            6002,
            nameof(ScratchDirectoryCleanupDeferred),
            "Acorin deferred cleanup of scratch directory '{Path}'");

        internal static readonly LogEvent ScratchLeaseDeleteFailedEvent = new(6003, nameof(ScratchLeaseDeleteFailed), "Acorin could not remove the scratch lease for '{Path}'");

        internal static readonly LogEvent ScratchSegmentCloseFailedEvent = new(
            6004,
            nameof(ScratchSegmentCloseFailed),
            "Acorin could not close a scratch segment after a failed open");

        internal static readonly LogEvent ScratchRecordRetirementDeferredEvent = new(
            6005,
            nameof(ScratchRecordRetirementDeferred),
            "Acorin deferred retirement of a scratch record");

        internal static readonly LogEvent ScratchRetirementsDeferredEvent = new(6006, nameof(ScratchRetirementsDeferred), "Acorin deferred retirement of scratch records");

        internal static readonly LogEvent ScratchCompactionDeferredEvent = new(6007, nameof(ScratchCompactionDeferred), "Acorin deferred scratch compaction");

        internal static readonly LogEvent ScratchCompactionFailedEvent = new(6008, nameof(ScratchCompactionFailed), "Acorin scratch compaction failed");

        internal static readonly LogEvent BackingFileDeletionDeferredEvent = new(
            6009,
            nameof(BackingFileDeletionDeferred),
            "Acorin deferred deletion of retired backing file '{Path}'");
    }
}
