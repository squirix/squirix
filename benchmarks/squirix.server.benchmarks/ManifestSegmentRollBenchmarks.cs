using System;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Benchmarks;
using Squirix.Server.Utils;

namespace Squirix.Server.Benchmarks;

/// <summary>End-to-end segment roll benchmarks including manifest publish on the journal I/O thread.</summary>
[SimpleJob(warmupCount: 1, iterationCount: 2)]
public class ManifestSegmentRollBenchmarks
{
    private const int FillPayloadBytes = 8_192;
    private const int OverflowPayloadSize = 16_000;
    private JournalBenchmarkHost? _host;
    private CacheKey _overflowKey = new("bench", "overflow");
    private byte[]? _overflowPayload;
    private int _rollsPerInvoke;

    /// <summary>Disposes benchmark resources.</summary>
    [IterationCleanup]
    public void Cleanup()
    {
        _overflowPayload = null;

        _host?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _host = null;
    }

    /// <summary>Forces segment rolls via oversized append frames (production roll + manifest path).</summary>
    /// <exception cref="InvalidOperationException">Thrown when the benchmark host was not initialized.</exception>
    [Benchmark]
    public async Task RollSegmentViaOverflowAppendAsync()
    {
        var host = ThrowHelper.Required(_host, "Benchmark host was not initialized.");
        var coordinator = host.Coordinator;
        var overflowPayload = ThrowHelper.Required(_overflowPayload, "Benchmark overflow payload was not initialized.");
        var overflowFrameLen = FrameLength(overflowPayload, _overflowKey);
        long start = 0;
        for (var i = 0; i < _rollsPerInvoke; i++)
        {
            await FillActiveSegmentNearCapacityAsync(coordinator, start, overflowFrameLen, CancellationToken.None).ConfigureAwait(false);
            start = coordinator.AppendedBytes;
            var segment = coordinator.CurrentSegmentIndex;
            await coordinator.AppendPutUnderGateAsync(_overflowKey, overflowPayload, CancellationToken.None).ConfigureAwait(false);
            await coordinator.AwaitDurabilityCommitAsync(CancellationToken.None).ConfigureAwait(false);
            if (coordinator.CurrentSegmentIndex != segment + 1)
                throw new InvalidOperationException("Overflow append did not roll exactly one WAL segment.");
        }
    }

    /// <summary>Creates journal host configured for 1 MiB segments.</summary>
    [IterationSetup]
    public void Setup() => CreateHostAsync().GetAwaiter().GetResult();

    private static async Task FillActiveSegmentNearCapacityAsync(WalCoordinator pipelined, long start, int overflowFrameLen, CancellationToken cancellationToken)
    {
        var fillPayload = new byte[FillPayloadBytes];
        Array.Fill(fillPayload, Convert.ToByte('x'));
        var fillKey = new CacheKey("bench", "fill");
        const long maxBytes = 1024L * 1024L;

        while (pipelined.AppendedBytes - start + WalBlockHeader.Segment.Length + overflowFrameLen <= maxBytes)
            await pipelined.AppendPutUnderGateAsync(fillKey, fillPayload, cancellationToken).ConfigureAwait(false);

        await pipelined.AwaitDurabilityCommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static int FrameLength(ReadOnlyMemory<byte> payload, CacheKey key)
    {
        var record = new JournalRecord
        {
            Sequence = 1,
            UnixMs = 1,
            Operation = JournalOperationKind.Put,
            Key = key,
            PutEntryBytes = payload,
        };
        return PreparedWalBlock.Prepare([record]).TotalLength;
    }

    private async Task CreateHostAsync()
    {
        _rollsPerInvoke = ManifestBenchmarkSupport.ResolveRollsPerInvoke();
        var options = new PersistenceOptions
        {
            JournalMaxSegmentMb = 1,
            JournalMaxSegmentCount = 1024,
        };
        _host = await JournalBenchmarkHost.CreateAsync("manifest-roll-bench", options, CancellationToken.None).ConfigureAwait(false);
        _overflowPayload = new byte[OverflowPayloadSize];
        Array.Fill(_overflowPayload, Convert.ToByte('z'));
        _overflowKey = new CacheKey("bench", "overflow");
    }
}
