using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.Services;

/// <summary>Reports confirmed range transitions without exposing keys or namespace names.</summary>
internal sealed class RangeHandoffEvents
{
    internal const string Category = "Squirix.Server.ClusterRuntime.Handoff";

    private static readonly LogEvent InvalidExport = new(4104, "InvalidRangeExport", "Invalid range export from {Source} to {Target} for attempt {Attempt}");

    private static readonly LogEvent PlanDeferred = new(
        4105,
        "RangePlanDeferred",
        "Range planning deferred source={Source} attempt={Attempt} reason={Reason} pressure={Pressure} storage={Storage} timestamp={Timestamp}");

    private static readonly LogEvent Sample = new(4102, "RangeHandoffSample", "RangeHandoffSample {Phase} {Source} {Target} {Attempt} {Timestamp} {Keys} {Bytes}");

    private static readonly LogEvent Scheduler = new(
        4103,
        "RangeExpansionProgress",
        "Expansion revision={Revision} ranges={Ranges} active={Active} pending={Pending} canStart={CanStart} pressure={Pressure} retry={Retry} lastError={LastError} storage={Storage} transitions={Transitions} timestamp={Timestamp}");

    private readonly IServerLogger _logger;

    internal RangeHandoffEvents(IServerLogger logger)
    {
        _logger = logger;
    }

    internal static string DescribeRetry(string operation, ulong revision, Exception error)
    {
        return error switch
        {
            ServerCallException call => $"{operation}@{revision}:{call.StatusCode} beforeAppend={call.RefusedBeforeAppend}",
            SquirixException failure => $"{operation}@{revision}:{failure.Code}",
            _ => $"{operation}@{revision}:{error.GetType().Name}",
        };
    }

    internal void Applied(RangeTransferRecord record)
    {
        var phase = record.Step switch
        {
            RangeTransferStep.Freeze => "frozen",
            RangeTransferStep.Seal => "target-ready",
            RangeTransferStep.Activate => "target-applied",
            RangeTransferStep.Retire => "source-retired",
            _ => null,
        };
        if (phase != null)
            Observe(record.Identity, phase);
    }

    internal void Deferred(RangeTransferIdentity id, string reason, in CatalogHandoffLoad.Sample pressure = default)
    {
        _ = Isolated.Run(
            (Logger: _logger, id.Parent.Owner, id.Attempt, reason, pressure),
            static state =>
            {
                if (state.Logger.IsEnabled(ServerLogLevel.Debug))
                {
                    PlanDeferred.Write(
                        state.Logger,
                        ServerLogLevel.Debug,
                        null,
                        (state.Owner, state.Attempt, state.reason, state.pressure.Pressure, DescribeStorage(state.pressure.Storage), Stopwatch.GetTimestamp()));
                }
            });
    }

    internal void ExportFailed(RangeTransferIdentity id, InvalidDataException error)
    {
        _ = Isolated.Run(
            (Logger: _logger, id.Parent.Owner, id.Target, id.Attempt, error),
            static state => InvalidExport.Write(state.Logger, ServerLogLevel.Error, state.error, (state.Owner, state.Target, state.Attempt)));
    }

    internal void Observe(RangeTransferIdentity id, string phase, int keys = 0, long bytes = 0)
    {
        _ = Isolated.Run(
            (Logger: _logger, id.Parent.Owner, id.Target, id.Attempt, phase, keys, bytes),
            static sample =>
            {
                if (!sample.Logger.IsEnabled(ServerLogLevel.Debug))
                    return;

                Sample.Write(
                    sample.Logger,
                    ServerLogLevel.Debug,
                    null,
                    (sample.phase, sample.Owner.ToString("N"), sample.Target.ToString("N"), sample.Attempt.ToString("N"), Stopwatch.GetTimestamp(), sample.keys, sample.bytes));
            });
    }

    internal void Report(CatalogCheckpoint catalog, (int Active, int Pending, bool CanStart) work, in CatalogHandoffLoad.Sample pressure, bool retry, string? error)
    {
        _ = Isolated.Run(
            (Logger: _logger, catalog, work, pressure, retry, error),
            static state =>
            {
                if (!state.Logger.IsEnabled(ServerLogLevel.Debug) || state.catalog.Ranges is not { } map)
                    return;

                var transitions = new StringBuilder();
                foreach (var item in map.Metadata.Decisions)
                {
                    if (item.Released != 0)
                        continue;

                    _ = transitions.Append(
                        CultureInfo.InvariantCulture,
                        $"[{item.Change.Attempt:N} transfer={item.Change.IsTransfer} reserved={item.Reservation} barrier={item.Barrier?.Index} ready={item.Ready?.Index} decision={item.Decision} aborted={item.Aborted} applied={item.Applied?.Index} published={item.Published} cleanup={item.Cleanup?.Index} source={item.Change.Parents[0].Owner:N}]");
                }

                Scheduler.Write(
                    state.Logger,
                    ServerLogLevel.Debug,
                    null,
                    (state.catalog.Revision, map.Routes.Length, state.work.Active, state.work.Pending, state.work.CanStart, state.pressure.Pressure, state.retry, state.error,
                        DescribeStorage(state.pressure.Storage), transitions.ToString(), Stopwatch.GetTimestamp()));
            });
    }

    private static string DescribeStorage(in CatalogHandoffLoad.StorageSignal signal)
    {
        var culture = CultureInfo.InvariantCulture;
        return signal.Reason switch
        {
            null => "none",
            "journal-latency" => string.Create(
                culture,
                $"{signal.Reason} group={signal.Group} ageMs={signal.AgeMs:F2} journalLatencyMs={signal.LatencyMs:F2} journalAppends={signal.Appends}"),
            "journal-high-water" => string.Create(culture, $"{signal.Reason} group={signal.Group} journalAppends={signal.Appends}"),
            "append-refused" => $"{signal.Reason} group={signal.Group}",
            "recent-slow-append" => string.Create(culture, $"{signal.Reason} group={signal.Group} ageMs={signal.AgeMs:F2} appendLatencyMs={signal.LatencyMs:F2}"),
            _ => string.Create(culture, $"{signal.Reason} group={signal.Group} ageMs={signal.AgeMs:F2}"),
        };
    }
}
