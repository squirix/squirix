using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>Allocation cost of the journal tracing decorator when no trace listener is attached.</summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 2, iterationCount: 5)]
public class JournalTracingBenchmarks
{
    private const int OperationsPerInvoke = 100_000;
    private readonly CacheKey _key = new("bench", "key");
    private TracingJournalCoordinatorDecorator? _decorated;
    private DurableMutationExecutor? _executor;
    private JournalBenchmarkHost? _host;
    private byte[] _putPayload = [];

    /// <summary>Disposes the journal coordinator created during setup.</summary>
    /// <returns>A task that completes when cleanup finishes.</returns>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        if (_decorated != null)
            await _decorated.DisposeAsync().ConfigureAwait(false);
        _executor = null;
        if (_host != null)
            await _host.DisposeAsync().ConfigureAwait(false);
        _host = null;
        _decorated = null;
    }

    /// <summary>Appends PUT operations through the tracing decorator and awaits durability after each append.</summary>
    /// <returns>A task that completes when all operations finish.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark host was not initialized.</exception>
    [Benchmark(OperationsPerInvoke = OperationsPerInvoke)]
    public async Task DecoratedAppendPutAsync()
    {
        var executor = ThrowHelper.Required(_executor, "Benchmark host was not initialized.");
        for (var i = 0; i < OperationsPerInvoke; i++)
            _ = await JournalBenchmarkHost.AppendPutAsync(executor, _key, _putPayload, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>Creates the journal coordinator and its tracing decorator.</summary>
    /// <returns>A task that completes when setup finishes.</returns>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        var options = new PersistenceOptions
        {
            JournalMaxSegmentMb = 64,
        };
        _host = await JournalBenchmarkHost.CreateAsync("journal-tracing-bench", options, CancellationToken.None).ConfigureAwait(false);
        _decorated = new TracingJournalCoordinatorDecorator(_host.Coordinator, new NoListenerTracer());
        _executor = new DurableMutationExecutor(_decorated, NullLogger<DurableMutationExecutor>.Instance) { Wal = _host.Executor.Wal };
        _putPayload = new byte[256];
        Array.Fill(_putPayload, Convert.ToByte('x'));
    }

    /// <summary>Tracer that reports tracing as disabled, like a production node without a listener.</summary>
    private sealed class NoListenerTracer : IJournalOperationTracer
    {
        bool IJournalOperationTracer.IsEnabled => false;

        IJournalOperationTraceScope? IJournalOperationTracer.Begin(JournalOperationKind kind, in JournalOperationTraceContext? context) => null;
    }
}
