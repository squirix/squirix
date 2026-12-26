using System;
using System.IO;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Diagnostics;

namespace Squirix.Server.TestKit.Logging;

/// <summary>Writes debug and higher node events to the test output when enabled for a test host.</summary>
internal sealed class TestHostLoggerFactory : IServerLoggerFactory
{
    private readonly TextWriter? _output;

    internal TestHostLoggerFactory(bool consoleLogging = true)
    {
        _output = consoleLogging ? TestLog.Output : null;
    }

    public IServerLogger CreateLogger(string categoryName) => _output != null ? new TestLogger(categoryName, _output) : NullLogger.Instance;

    public void Dispose()
    {
    }

    private sealed class TestLogger : IServerLogger
    {
        private readonly string _categoryName;
        private readonly TextWriter _output;

        internal TestLogger(string categoryName, TextWriter output)
        {
            _categoryName = categoryName;
            _output = output;
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(ServerLogLevel logLevel) => logLevel is >= ServerLogLevel.Debug and < ServerLogLevel.None;

        public void Log<TState>(ServerLogLevel logLevel, ServerLogEventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
                _output.WriteLine($"{logLevel}: {_categoryName}[{eventId.Id}] {formatter(state, exception)}{(exception == null ? null : $"{Environment.NewLine}{exception}")}");
        }
    }
}
