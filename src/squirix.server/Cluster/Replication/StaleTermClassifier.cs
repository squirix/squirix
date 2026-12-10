using System;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Classifies stale-term server responses that authorize at most one reroute to another endpoint.</summary>
internal static class StaleTermClassifier
{
    /// <summary>Determines whether <paramref name="exception" /> reports a stale term.</summary>
    /// <param name="exception">The gRPC transport exception from the attempted endpoint.</param>
    /// <returns>The classification verdict for the response.</returns>
    internal static StaleTermVerdict Classify(ServerCallException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return Classify(exception.StatusCode, exception.Message);
    }

    /// <summary>Determines whether the status identifies a stale term.</summary>
    /// <param name="statusCode">The gRPC status code.</param>
    /// <param name="detail">The gRPC status detail string.</param>
    /// <returns>The classification verdict for the status.</returns>
    internal static StaleTermVerdict Classify(FrameStatus statusCode, string? detail) =>
        statusCode == FrameStatus.FailedPrecondition && string.Equals(detail, RefusalCodes.StaleTerm, StringComparison.Ordinal)
            ? StaleTermVerdict.Stale
            : StaleTermVerdict.Current;
}
