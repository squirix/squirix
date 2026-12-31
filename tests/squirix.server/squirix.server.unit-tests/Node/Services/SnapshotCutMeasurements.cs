using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.UnitTests.Node.App;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Isolate the drain and capture interval from serialization on the same durable prefix.</summary>
public sealed class SnapshotCutMeasurements : IsolatedStorageTestBase
{
    private const int Keys = 4096;

    /// <summary>Compare both capture paths without competing writers, then verify the external merge.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Explicit]
    public async Task PairedCuts(CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var owner = TestCache.CreateStoredValue(TimeProvider.System);
        var writes = CapacityWriteTests.Writes(journal.Journal, owner);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(new byte[2048]), 1);
        for (var offset = 0; offset < Keys; offset += 32)
        {
            var tasks = new List<Task>(32);
            for (var i = offset; i < offset + 32; i++)
            {
                var key = CacheKey.Default(i.ToString(CultureInfo.InvariantCulture));
                tasks.Add(writes.SetEntryAsync(string.Empty, key, entry, token).AsTask());
            }

            await Task.WhenAll(tasks);
        }

        var capture = new CacheSnapshotCapture(owner);
        var items = new List<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)>(Keys);
        double[][] durations = [new double[21], new double[21]];
        for (var step = 0; step < 50; step++)
        {
            var pair = step / 2;
            var mode = (pair + step) & 1;
            items.Clear();
            var elapsed = await journal.Journal.ExecuteSnapshotCutAsync(
                (mode, capture, items, journal, Started: Stopwatch.GetTimestamp()),
                static async (state, _, ct) =>
                {
                    var now = TimeProvider.System.GetUtcNow().UtcDateTime;
                    if (state.mode == 0)
                        await state.capture.CaptureEntriesAsync(state.items, now, ct);

                    return (state.journal.Journal.CurrentSegmentIndex, state.journal.Journal.NextSequence, now);
                },
                static (state, _, _, _) => ValueTask.FromResult(Stopwatch.GetElapsedTime(state.Started).TotalMicroseconds),
                token);
            _ = await Assert.That(items.Count).IsEqualTo(mode == 0 ? Keys : 0);
            if (pair >= 4)
                durations[mode][pair - 4] = elapsed;
        }

        await MeasureMergeAsync(journal, durations, token);
    }

    private static async Task MeasureMergeAsync(StallableJournal journal, double[][] durations, CancellationToken token)
    {
        using var merge = new SnapshotMerge(journal.Options.DataDir, token);
        var started = Stopwatch.GetTimestamp();
        var image = merge.Build(1, null, journal.Journal.CurrentSegmentIndex, Keys, null);
        var elapsed = Stopwatch.GetElapsedTime(started);
        var loaded = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(image.Path, null, token);
        _ = await Assert.That(loaded.Entries.Count).IsEqualTo(Keys);
        _ = await Assert.That(merge.PeakBatchBytes).IsBetween(8388608L, 8388608L + 4096);
        var output = new System.Text.StringBuilder();
        _ = output.AppendLine(string.Create(CultureInfo.InvariantCulture, $"runtime={Environment.Version} merge_ms={elapsed.TotalMilliseconds} batch={merge.PeakBatchBytes}"));
        for (var i = 0; i < 21; i++)
            _ = output.AppendLine(string.Create(CultureInfo.InvariantCulture, $"{durations[0][i]} {durations[1][i]}"));

        await using var stream = Console.OpenStandardOutput();
        await stream.WriteAsync(System.Text.Encoding.UTF8.GetBytes(output.ToString()), token);
    }
}
