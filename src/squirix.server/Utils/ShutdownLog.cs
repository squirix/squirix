using System;
using Squirix.Server.Logging;

namespace Squirix.Server.Utils;

internal static class ShutdownLog
{
    internal static void DeferredReleaseFailed(IServerLogger logger, Exception exception)
    {
        if (logger.IsEnabled(ServerLogLevel.Error))
            Events.DeferredReleaseFailedEvent.Write(logger, ServerLogLevel.Error, exception, ValueTuple.Create());
    }

    internal static void WorkerShutdownTimeout(IServerLogger logger)
    {
        if (logger.IsEnabled(ServerLogLevel.Error))
            Events.WorkerShutdownTimeoutEvent.Write(logger, ServerLogLevel.Error, null, ValueTuple.Create());
    }

    private static class Events
    {
        internal static readonly LogEvent DeferredReleaseFailedEvent = new(3101, nameof(DeferredReleaseFailed), "Deferred node shutdown or storage release failed");

        internal static readonly LogEvent WorkerShutdownTimeoutEvent = new(
            3100,
            nameof(WorkerShutdownTimeout),
            "Node workers exceeded the 30-second shutdown budget. Storage release is deferred until shutdown completes");
    }
}
