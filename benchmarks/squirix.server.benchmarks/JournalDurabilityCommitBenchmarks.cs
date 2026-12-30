using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>Sequential and concurrent durable WAL writes.</summary>
[MemoryDiagnoser]
[SimpleJob(warmupCount: 1, iterationCount: 3)]
public class JournalDurabilityCommitBenchmarks
{
    private const int ConcurrentWriters = 8;
    private const int OperationsPerSequentialInvoke = 1_000;
    private const int OperationsPerWriter = 250;
    private readonly CacheKey[] _keys = new CacheKey[ConcurrentWriters];
    private JournalBenchmarkHost? _host;
    private CacheKey _key = new("bench", "key");
    private byte[] _putPayload = new byte[256];

    /// <summary>Gets group-commit max wait values (zero drains the ready backlog without waiting).</summary>
    public static IEnumerable<TimeSpan> GroupCommitMaxWaitValues
    {
        get
        {
            yield return TimeSpan.Zero;
            yield return TimeSpan.FromMilliseconds(1);
        }
    }

    /// <summary>Gets or sets the group commit wait values.</summary>
    [ParamsSource(nameof(GroupCommitMaxWaitValues))]
    public TimeSpan GroupCommitMaxWait { get; set; }

    /// <summary>Writes one durable PUT at a time.</summary>
    /// <returns>A task that completes when all operations finish.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark host was not initialized.</exception>
    [Benchmark(OperationsPerInvoke = OperationsPerSequentialInvoke)]
    public async Task AppendPutAndAwaitDurabilityAsync()
    {
        var executor = ThrowHelper.Required(_host, "Benchmark host was not initialized.").Executor;
        for (var i = 0; i < OperationsPerSequentialInvoke; i++)
            _ = await JournalBenchmarkHost.AppendPutAsync(executor, _key, _putPayload, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>Writes independent keys concurrently so the WAL can share flushes.</summary>
    /// <returns>A task that completes when all operations finish.</returns>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark host was not initialized.</exception>
    [Benchmark(OperationsPerInvoke = ConcurrentWriters * OperationsPerWriter)]
    public Task AppendConcurrentAsync()
    {
        var executor = ThrowHelper.Required(_host, "Benchmark host was not initialized.").Executor;
        return Parallel.ForEachAsync(
            _keys,
            new ParallelOptions { MaxDegreeOfParallelism = ConcurrentWriters },
            async (key, cancellationToken) =>
            {
                for (var i = 0; i < OperationsPerWriter; i++)
                    _ = await JournalBenchmarkHost.AppendPutAsync(executor, key, _putPayload, cancellationToken).ConfigureAwait(false);
            });
    }

    /// <summary>Disposes the journal coordinator created during setup.</summary>
    /// <returns>A task that completes when cleanup finishes.</returns>
    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        if (_host != null)
            await _host.DisposeAsync().ConfigureAwait(false);
        _host = null;
    }

    /// <summary>Creates the journal coordinator and payload for the current parameter set.</summary>
    /// <returns>A task that completes when setup finishes.</returns>
    [GlobalSetup]
    public async Task SetupAsync()
    {
        var options = new PersistenceOptions
        {
            JournalGroupCommitMaxWait = GroupCommitMaxWait,
            JournalGroupCommitMaxBatch = 32,
            JournalMaxSegmentMb = 64,
        };
        _host = await JournalBenchmarkHost.CreateAsync("durability-commit-bench", options, CancellationToken.None).ConfigureAwait(false);
        _putPayload = new byte[256];
        Array.Fill(_putPayload, Convert.ToByte('x'));
        _key = new CacheKey("bench", "durability");
        for (var i = 0; i < _keys.Length; i++)
            _keys[i] = new CacheKey("bench", i.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }
}
