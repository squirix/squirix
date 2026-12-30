using System;
using System.IO;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Diagnostics;
using TUnit.Core;

namespace Squirix.Server.TestKit.Logging;

/// <summary>Shares a bounded diagnostic tail across the nodes of a test.</summary>
internal sealed class TestHostLoggerFactory : IServerLoggerFactory
{
    private readonly TextWriter? _output;
    private readonly FailureTrace<Entry>? _trace;

    internal TestHostLoggerFactory(bool consoleLogging = true)
    {
        _output = consoleLogging ? TestLog.Output : null;
        if (consoleLogging && TestContext.Current is { } test)
            _trace = FailureTrace<Entry>.For(test, static item => item.Describe());
    }

    public IServerLogger CreateLogger(string categoryName) => _output != null ? new TestLogger(categoryName, _output, _trace) : NullLogger.Instance;

    public void Dispose()
    {
    }

    private readonly record struct Entry(ServerLogLevel Level, string Category, int Id, string Message, Exception? Error)
    {
        internal string Describe() => $"{Level}: {Category}[{Id}] {Message}{(Error == null ? null : $"{Environment.NewLine}{Error}")}";
    }

    private sealed class TestLogger : IServerLogger
    {
        private readonly string _categoryName;
        private readonly TextWriter _output;

        private readonly FailureTrace<Entry>? _trace;

        internal TestLogger(string categoryName, TextWriter output, FailureTrace<Entry>? trace)
        {
            _categoryName = categoryName;
            _output = output;
            _trace = trace;
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(ServerLogLevel logLevel) => logLevel is >= ServerLogLevel.Debug and < ServerLogLevel.None;

        public void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
                return;

            // Snapshot caller-owned state now. Stack traces are expensive and only useful on failure.
            var entry = new Entry(logLevel, _categoryName, eventId.Id, formatter(state, exception), exception);
            if (_trace == null)
            {
                _output.WriteLine(entry.Describe());
                return;
            }

            _trace.Record(entry);
            if (logLevel >= ServerLogLevel.Warning)
                _output.WriteLine($"{logLevel}: {_categoryName}[{eventId.Id}] {entry.Message} {exception?.Message}");
        }
    }
}
