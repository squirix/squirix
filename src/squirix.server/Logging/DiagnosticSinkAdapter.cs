using System;
using Squirix.Server.Acorin;

namespace Squirix.Server.Logging;

/// <summary>Adapts a server logger to the engine diagnostic sink port.</summary>
internal sealed class DiagnosticSinkAdapter : IDiagnosticSink
{
    private readonly IServerLogger _logger;

    internal DiagnosticSinkAdapter(IServerLogger logger)
    {
        ArgumentNullException.ThrowIfNull(logger);
        _logger = logger;
    }

    public bool IsEnabled(DiagnosticSeverity logLevel) => _logger.IsEnabled(MapLevel(logLevel));

    public void Log(DiagnosticSeverity logLevel, DiagnosticCode eventId, string message, Exception? exception) => _logger.Log(
        MapLevel(logLevel),
        new ServerLogEventId(eventId.Id, eventId.Name),
        message,
        exception,
        static (state, _) => state);

    private static ServerLogLevel MapLevel(DiagnosticSeverity level) => level switch
    {
        DiagnosticSeverity.Trace => ServerLogLevel.Trace,
        DiagnosticSeverity.Debug => ServerLogLevel.Debug,
        DiagnosticSeverity.Information => ServerLogLevel.Information,
        DiagnosticSeverity.Warning => ServerLogLevel.Warning,
        DiagnosticSeverity.Error => ServerLogLevel.Error,
        DiagnosticSeverity.Critical => ServerLogLevel.Critical,
        _ => ServerLogLevel.None,
    };
}
