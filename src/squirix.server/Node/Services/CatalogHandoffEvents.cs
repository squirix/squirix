using System.Diagnostics;
using Squirix.Server.Logging;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Records observed, committed handoff boundaries and exact encoded image sizes.</summary>
internal sealed class CatalogHandoffEvents
{
    internal const string Category = "Squirix.Server.Cluster.Handoff";

    private static readonly LogEvent Sample = new(
        4101, "SlotHandoffSample", "SlotHandoffSample {Phase} {Slot} {Claim} {Attempt} {Timestamp} {Keys} {Bytes}");

    private readonly IServerLogger _logger;

    internal CatalogHandoffEvents(IServerLogger logger)
    {
        _logger = logger;
        Ranges = new RangeHandoffEvents(logger);
    }

    internal RangeHandoffEvents Ranges { get; }

    internal void Observe(HandoffInterval interval, string phase, int keys = 0, long bytes = 0)
    {
        if (!_logger.IsEnabled(ServerLogLevel.Debug))
            return;

        Sample.Write(_logger, ServerLogLevel.Debug, null, (phase, interval.Slot, interval.ClaimIndex, interval.AttemptIndex, Stopwatch.GetTimestamp(), keys, bytes));
    }
}
