using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Node.App;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>A snapshot whose checkpoint flush is stalled publishes only after a successful ack.</summary>
[Immutable]
public sealed class CoordinatorStallTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    private readonly Meter _testMeter = new("test");

    /// <summary>Once a snapshot has published, the capture buffers hold no entry or idempotency record references.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CaptureBuffersAreEmptyAfterPublish(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        List<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)>? items = null;
        var capture = ISnapshotEntryCapture.Mock(MockBehavior.Strict);
        _ = capture.CaptureEntriesAsync(Arg.Any<List<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)>>(), Arg.Any<DateTime>(), Arg.Any<CancellationToken>())
                   .ReturnsAsync((buffer, _, _) =>
                    {
                        buffer.Add((CacheKey.Default("k"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"))));
                        items = buffer;
                        return ValueTask.CompletedTask;
                    });
        var opt = ServerJsonSerializer.Deserialize<TriggerOptions>("""{"minGapBetweenSnapshots":"00:00:00","snapshotEveryNOps":1}""")!;
        var deps = new CoordinatorDependencies(capture.Object, StoreFactory.CreateWriter(journal.Options), journal.Ledger, "n", NoOpSnapshotTelemetry.Instance);
        var snapshots = new Coordinator(opt, journal.Journal, deps, TimeProvider.System);
        await journal.Journal.AppendPutAsync(CacheKey.Default("a"), JournalEntryPayloadKit.EncodePut("a"), cancellationToken);

        _ = await snapshots.SnapshotAsync(journal.Journal, cancellationToken);

        var manifest = await journal.Ledger.ReadCurrentOrDefaultAsync(cancellationToken);
        _ = await Assert.That(manifest.LastSnapshot).IsNotNull();
        var snapshotItems = await Assert.That<List<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)>>(items).IsNotNull();
        _ = await Assert.That(snapshotItems.Count).IsEqualTo(0);
    }

    /// <summary>A manifest rewritten while the snapshot waits for its checkpoint ack, as a compaction does, aborts the publish.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishAbortsOnManifestChange(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        var snapshots = CreateCoordinator(journal);

        await StallNextFlushAsync(journal, cancellationToken);
        var snapshot = snapshots.SnapshotAsync(journal.Journal, cancellationToken).AsTask();
        await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var moved = new State
        {
            CurrentJournal = 2,
            NextSequence = 2,
            LastSnapshot = new SnapshotRef { Index = 7, CreatedUtc = DateTime.UtcNow, ReplayFromJournalSegment = 2 },
        };
        await journal.Ledger.WriteAsync(moved, cancellationToken);
        journal.Writer.Flush.Release();
        _ = await Assert.That(await snapshot).IsFalse();

        var manifest = await journal.Ledger.ReadCurrentOrDefaultAsync(cancellationToken);
        _ = await Assert.That(manifest.LastSnapshot?.Index).IsEqualTo(7);
    }

    /// <summary>A snapshot canceled while it waits for its checkpoint ack is not published, even though the flush later succeeds.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishAbortsWhenAckWaitCanceled(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        var snapshots = CreateCoordinator(journal);
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        await StallNextFlushAsync(journal, cancellationToken);
        var snapshot = snapshots.SnapshotAsync(journal.Journal, caller.Token).AsTask();
        await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        await caller.CancelAsync();
        journal.Writer.Flush.Release();

        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(snapshot, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        var manifest = await journal.Ledger.ReadCurrentOrDefaultAsync(cancellationToken);
        _ = await Assert.That(manifest.LastSnapshot).IsNull();
    }

    /// <summary>A checkpoint ack faulted by a failing fsync aborts the snapshot: no manifest entry, no completion event.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishAbortsWhenCheckpointAckFaults(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        var snapshots = CreateCoordinator(journal);

        await StallNextFlushAsync(journal, cancellationToken);
        var snapshot = snapshots.SnapshotAsync(journal.Journal, cancellationToken).AsTask();
        await journal.Writer.Flush.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var failure = new IOException("simulated fsync failure");
        journal.Writer.Flush.ReleaseWithFailure(failure);

        var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(snapshot, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(error.InnerException).IsSameReferenceAs(failure);
        var manifest = await journal.Ledger.ReadCurrentOrDefaultAsync(cancellationToken);
        _ = await Assert.That(manifest.LastSnapshot).IsNull();
        _ = await Assert.That(snapshots.IsInFlight).IsFalse();
    }

    /// <summary>A snapshot publishes while the node reports critical memory pressure.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SnapshotPublishesWhileMemoryIsCritical(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        var cache = TestCache.CreateStoredValue(TimeProvider.System);
        cache.Set(CacheKey.Default("k"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v")), cancellationToken);
        var pressure = new CriticalMemoryPressureReader(new StateEvaluator(new PressureOptions { MaxEstimatedCacheBytes = 1 }), new MemoryUsageAccounting(cache));
        var snapshots = CreateCoordinator(journal, cache);
        await journal.Journal.AppendPutAsync(CacheKey.Default("k"), JournalEntryPayloadKit.EncodePut("v"), cancellationToken);

        _ = await Assert.That(await snapshots.SnapshotAsync(journal.Journal, cancellationToken)).IsTrue();

        var manifest = await journal.Ledger.ReadCurrentOrDefaultAsync(cancellationToken);
        _ = await Assert.That(pressure.IsCritical()).IsTrue();
        _ = await Assert.That(manifest.LastSnapshot).IsNotNull();
    }

    /// <summary>The current cut waits for a gap even when a later durable write is already visible.</summary>
    /// <param name="incremental">Build from the WAL instead of capturing the owner.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CutDrainsOutOfOrderApply(bool incremental, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var cache = TestCache.CreateStoredValue(TimeProvider.System);
        var snapshots = CreateCoordinator(journal, cache, incremental);
        var queue = journal.Journal.ReadyQueue;
        var window = queue.ApplyWindow!;
        var available = window.Available;
        var first = CacheKey.Default("first");
        var later = CacheKey.Default("later");
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(11), 1);
        var pending = await queue.TakeAsync(0, 512, token);
        pending.PublishPut(first, JournalEntryPayloadKit.Encode(entry));
        _ = await Assert.That(await pending.Completion).IsEqualTo(1UL);
        var writes = CapacityWriteTests.Writes(journal.Journal, cache);
        await CapacityWriteTests.PutAsync(writes, later, 22, token).WaitAsync(StallTimeout, TimeProvider.System, token);

        _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(3UL);
        _ = await Assert.That(window.Through).IsEqualTo(0UL);
        _ = await Assert.That(cache.GetEntry(first, token)).IsNull();
        _ = await Assert.That(cache.GetEntry(later, token)?.Value.Integer).IsEqualTo(22L);

        var cut = snapshots.SnapshotAsync(journal.Journal, token).AsTask();
        var reopened = window.Gate.WaitOpenAsync(token).AsTask();
        try
        {
            _ = await Assert.That(reopened.IsCompleted).IsFalse();
            _ = await Assert.That(window.Through).IsEqualTo(0UL);
            _ = await Assert.That(File.Exists(SnapshotFileName.BuildPath(Dir, 1))).IsFalse();
            _ = await Assert.That(cut.IsCompleted).IsFalse();
            _ = await Assert.That((await journal.Ledger.ReadCurrentOrDefaultAsync(token)).LastSnapshot).IsNull();
        }
        finally
        {
            _ = await pending.ApplyAsync((cache, first, entry), static (state, ct) =>
            {
                state.cache.Set(state.first, state.entry, ct);
                return ValueTask.FromResult(true);
            });
        }

        _ = await Assert.That(await cut.WaitAsync(StallTimeout, TimeProvider.System, token)).IsTrue();
        await reopened.WaitAsync(StallTimeout, TimeProvider.System, token);
        _ = await Assert.That(window.Through).IsEqualTo(2UL);
        _ = await Assert.That(window.Available).IsEqualTo(available);
        var manifest = await journal.Ledger.ReadCurrentOrDefaultAsync(token);
        var snapshot = await Assert.That(manifest.LastSnapshot).IsNotNull();
        _ = await Assert.That(snapshot.LastAppliedSequence).IsEqualTo(2UL);
        var path = SnapshotFileName.BuildPath(Dir, snapshot.Index);
        await CheckDrainedImageAsync(path, first, later, incremental, token);
    }

    /// <inheritdoc />
    protected override void DisposeManaged()
    {
        base.DisposeManaged();
        _testMeter.Dispose();
    }

    private static async Task CheckDrainedImageAsync(string path, CacheKey first, CacheKey later, bool incremental, CancellationToken token)
    {
        if (incremental)
        {
            var generation = await Assert.That(SnapshotGeneration.Read(path)).IsNotNull();
            _ = await Assert.That(generation.Through).IsEqualTo(2UL);
        }

        var image = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(path, null, token);
        _ = await Assert.That(image.Entries.Count).IsEqualTo(2);
        _ = await Assert.That(image.Entries.Find(row => row.Key == first).Entry.Value.Integer).IsEqualTo(11L);
        _ = await Assert.That(image.Entries.Find(row => row.Key == later).Entry.Value.Integer).IsEqualTo(22L);
    }

    private static Coordinator CreateCoordinator(StallableJournal journal, ICacheOwner<StoredValue>? existingCache = null, bool incremental = false)
    {
        var persistence = journal.Options;
        var opt = ServerJsonSerializer.Deserialize<TriggerOptions>("""{"minGapBetweenSnapshots":"00:00:00","snapshotEveryNOps":1}""")!;
        var cache = existingCache ?? TestCache.CreateStoredValue(TimeProvider.System);
        var deps = new CoordinatorDependencies(new CacheSnapshotCapture(cache), StoreFactory.CreateWriter(persistence), journal.Ledger, "n", NoOpSnapshotTelemetry.Instance)
        {
            IncrementalExpiry = incremental ? CacheExpiryAuthority.LocalClock : null,
        };
        return new Coordinator(opt, journal.Journal, deps, TimeProvider.System);
    }

    private static async Task StallNextFlushAsync(StallableJournal journal, CancellationToken cancellationToken)
    {
        await journal.Journal.AppendPutAsync(CacheKey.Default("a"), JournalEntryPayloadKit.EncodePut("a"), cancellationToken);
        journal.Writer.Flush.Arm();
        await journal.EnqueueAsync(CacheKey.Default("a"), JournalEntryPayloadKit.EncodePut("a"), cancellationToken);
    }
}
