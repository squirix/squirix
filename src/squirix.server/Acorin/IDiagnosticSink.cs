using System;

namespace Squirix.Server.Acorin;

/// <summary>Receives Acorin engine diagnostics without depending on the host logging layer.</summary>
internal interface IDiagnosticSink
{
    /// <summary>Checks whether events at the specified severity are enabled.</summary>
    /// <param name="logLevel">Severity to check.</param>
    /// <returns><see langword="true" /> when the severity is enabled.</returns>
    bool IsEnabled(DiagnosticSeverity logLevel);

    /// <summary>Writes one Acorin diagnostic event.</summary>
    /// <param name="logLevel">Severity of the event.</param>
    /// <param name="eventId">Event identifier and name.</param>
    /// <param name="message">Formatted event message.</param>
    /// <param name="exception">Associated exception, when present.</param>
    void Log(DiagnosticSeverity logLevel, DiagnosticCode eventId, string message, Exception? exception);
}
