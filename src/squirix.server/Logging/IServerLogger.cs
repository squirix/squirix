using System;
using Squirix.Server.Acorin;

namespace Squirix.Server.Logging;

/// <summary>Writes events and correlation scopes for one node category.</summary>
internal interface IServerLogger : IEngineLogger
{
    bool IsScopeEnabled => true;

    IDisposable? BeginScope<TState>(TState state)
        where TState : notnull => null;

    bool IsEnabled(ServerLogLevel logLevel);

    void LogWithScope<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter, object? scope) =>
        Log(logLevel, eventId, state, exception, formatter);

    void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter);

    bool IEngineLogger.IsEnabled(EngineLogLevel logLevel) => IsEnabled(MapLevel(logLevel));

    void IEngineLogger.Log(EngineLogLevel logLevel, EngineLogEventId eventId, string message, Exception? exception) =>
        Log(MapLevel(logLevel), new ServerLogEventId(eventId.Id, eventId.Name), message, exception, static (state, _) => state);

    private static ServerLogLevel MapLevel(EngineLogLevel level) => level switch
    {
        EngineLogLevel.Trace => ServerLogLevel.Trace,
        EngineLogLevel.Debug => ServerLogLevel.Debug,
        EngineLogLevel.Information => ServerLogLevel.Information,
        EngineLogLevel.Warning => ServerLogLevel.Warning,
        EngineLogLevel.Error => ServerLogLevel.Error,
        EngineLogLevel.Critical => ServerLogLevel.Critical,
        _ => ServerLogLevel.None,
    };
}
