using System.Diagnostics;
using Squirix.Server.Logging;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.Services;

/// <summary>Reports confirmed range transitions without exposing keys or namespace names.</summary>
internal sealed class RangeHandoffEvents
{
    internal const string Category = "Squirix.Server.Cluster.Handoff";

    private static readonly LogEvent Sample = new(
        4102, "RangeHandoffSample", "RangeHandoffSample {Phase} {Source} {Target} {Attempt} {Timestamp} {Keys} {Bytes}");

    private readonly IServerLogger _logger;

    internal RangeHandoffEvents(IServerLogger logger)
    {
        _logger = logger;
    }

    internal void Observe(RangeTransferIdentity id, string phase, int keys = 0, long bytes = 0)
    {
        _ = Isolated.Run((Logger: _logger, id.Parent.Owner, id.Target, id.Attempt, phase, keys, bytes), static sample =>
        {
            if (!sample.Logger.IsEnabled(ServerLogLevel.Debug))
                return;

            Sample.Write(
                sample.Logger,
                ServerLogLevel.Debug,
                null,
                (sample.phase, sample.Owner.ToString("N"), sample.Target.ToString("N"), sample.Attempt.ToString("N"),
                    Stopwatch.GetTimestamp(), sample.keys, sample.bytes));
        });
    }
}
