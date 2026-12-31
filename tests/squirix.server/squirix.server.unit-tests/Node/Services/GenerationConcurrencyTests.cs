using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Node.App;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verify independent progress under a stalled generation flush and a pinned reader.</summary>
public sealed class GenerationConcurrencyTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    /// <summary>Neither a blocked partition flush nor a slow reader may prevent later durable writes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WritesPassStalledPartitionAndReader(CancellationToken token)
    {
        var key = CacheKey.Default("first");
        var other = CacheKey.Default("later");
        await using (var journal = await StallableJournal.CreateAsync(Dir, true, token))
        {
            var owner = TestCache.CreateStoredValue(TimeProvider.System);
            var writes = CapacityWriteTests.Writes(journal.Journal, owner);
            using var release = new ManualResetEventSlim();
            var stalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var snapshots = Create(journal, stalled, release);
            await CapacityWriteTests.PutAsync(writes, key, 1, token);
            var pending = Task.Run(() => snapshots.SnapshotAsync(journal.Journal, token).AsTask(), token);
            try
            {
                await stalled.Task.WaitAsync(Limit, TimeProvider.System, token);
                await CapacityWriteTests.PutAsync(writes, other, 2, token).WaitAsync(Limit, TimeProvider.System, token);
                await CapacityWriteTests.PutAsync(writes, key, 3, token).WaitAsync(Limit, TimeProvider.System, token);
                _ = await Assert.That(pending.IsCompleted).IsFalse();
                _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(4UL);
            }
            finally
            {
                release.Set();
                _ = await Assert.That(await pending.WaitAsync(Limit, TimeProvider.System, token)).IsTrue();
            }

            var path = SnapshotFileName.BuildPath(Dir, 1);
            using (journal.Ledger.PinGeneration())
            {
                var state = await journal.Ledger.ReadCurrentOrDefaultAsync(token);
                _ = await Assert.That(state.LastSnapshot?.LastAppliedSequence).IsEqualTo(1UL);
                await CapacityWriteTests.PutAsync(writes, other, 4, token);
                _ = await Assert.That(await snapshots.SnapshotAsync(journal.Journal, token)).IsTrue();
                var image = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(path, null, token);
                _ = await Assert.That(image.Entries.Count).IsEqualTo(1);
                _ = await Assert.That(image.Entries[0].Key).IsEqualTo(key);
                _ = await Assert.That(image.Entries[0].Entry.Value.Integer).IsEqualTo(1L);
                await CapacityWriteTests.PutAsync(writes, other, 5, token);
            }

            await path.WaitUntilAsync(static file => !File.Exists(file), Limit, TimeProvider.System, token);
        }

        var cache = await new JournalReplayKit(Dir).RecoverAsync<StoredValue>(TimeProvider.System, token);
        _ = await Assert.That(cache.GetEntry(key, token)?.Value.Integer).IsEqualTo(3L);
        _ = await Assert.That(cache.GetEntry(other, token)?.Value.Integer).IsEqualTo(5L);
    }

    /// <summary>A failed partition cannot publish a partial image or leave a sibling writing after the pin is released.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FailedPartitionJoinsOtherWriters(CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, true, token);
        var writes = CapacityWriteTests.Writes(journal.Journal, TestCache.CreateStoredValue(TimeProvider.System));
        using var release = new ManualResetEventSlim();
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = 0;
        var writer = new SnapshotWriter(Dir)
        {
            ObserveSync = (path, after) =>
            {
                if (after || !path.EndsWith(".tmp", StringComparison.Ordinal) || !path.Contains(".part", StringComparison.Ordinal))
                    return;

                var position = Interlocked.Increment(ref started);
                if (position == 1 && !release.Wait(Limit, CancellationToken.None))
                    throw new TimeoutException("Sibling flush stayed blocked.");

                if (position == 2)
                {
                    failed.SetResult();
                    throw new IOException("Partition sync failed.");
                }
            },
        };
        var snapshots = Create(journal, writer);
        for (var i = 0; i < 32; i++)
            await CapacityWriteTests.PutAsync(writes, CacheKey.Default($"partition-{i}"), i, token);

        var pending = Task.Run(() => snapshots.SnapshotAsync(journal.Journal, token).AsTask(), token);
        try
        {
            await failed.Task.WaitAsync(Limit, TimeProvider.System, token);
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            _ = await Assert.That(snapshots.IsInFlight).IsTrue();
        }
        finally
        {
            release.Set();
        }

        var error = await NodeAsyncAssert.ThrowsAsync<IOException, bool>(new ValueTask<bool>(pending), Limit, TimeProvider.System, token);
        _ = await Assert.That(error.Message).IsEqualTo("Partition sync failed.");
        _ = await Assert.That((await journal.Ledger.ReadCurrentOrDefaultAsync(token)).LastSnapshot).IsNull();
        _ = await Assert.That(Directory.GetFiles(Dir, "snp-*.tmp")).IsEmpty();
        _ = await Assert.That(await snapshots.SnapshotAsync(journal.Journal, token)).IsTrue();
        var state = await journal.Ledger.ReadCurrentOrDefaultAsync(token);
        var path = SnapshotFileName.BuildPath(Dir, state.LastSnapshot!.Index);
        var image = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(path, null, token);
        _ = await Assert.That(image.Entries.Count).IsEqualTo(32);
    }

    /// <summary>A failed directory sync releases ownership and the retention pin before a retry.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FailedGenerationReleasesFilesAndPin(CancellationToken token)
    {
        var key = CacheKey.Default("overwrite");
        var failed = SnapshotFileName.BuildPath(Dir, 2);
        var orphan = SnapshotGeneration.PartPath(failed, SnapshotRow.Create(key, []).Number);
        await using (var journal = await StallableJournal.CreateAsync(Dir, true, token))
        {
            var writes = CapacityWriteTests.Writes(journal.Journal, TestCache.CreateStoredValue(TimeProvider.System));
            var writer = new SnapshotWriter(Dir)
            {
                ObserveSync = (path, after) =>
                {
                    if (!after && string.Equals(path, failed + ".tmp", StringComparison.Ordinal))
                        throw new IOException("Generation directory sync failed.");
                },
            };
            var snapshots = Create(journal, writer);
            await CapacityWriteTests.PutAsync(writes, key, 1, token);
            _ = await Assert.That(await snapshots.SnapshotAsync(journal.Journal, token)).IsTrue();
            await CapacityWriteTests.PutAsync(writes, key, 2, token);
            var failure = await NodeAsyncAssert.ThrowsAsync<IOException, bool>(snapshots.SnapshotAsync(journal.Journal, token), Limit, TimeProvider.System, token);
            _ = await Assert.That(failure.Message).IsEqualTo("Generation directory sync failed.");
            _ = await Assert.That(snapshots.IsInFlight).IsFalse();
            _ = await Assert.That((await journal.Ledger.ReadCurrentOrDefaultAsync(token)).LastSnapshot?.Index).IsEqualTo(1);
            _ = await Assert.That(Directory.GetFiles(Dir, "snp-*.tmp")).IsEmpty();
            _ = await Assert.That(File.Exists(failed)).IsFalse();
            using (var handle = File.OpenHandle(orphan, FileMode.Open, FileAccess.Read, FileShare.None))
                _ = await Assert.That(RandomAccess.GetLength(handle)).IsGreaterThan(0L);

            await CapacityWriteTests.PutAsync(writes, key, 3, token).WaitAsync(Limit, TimeProvider.System, token);
            _ = await Assert.That(await snapshots.SnapshotAsync(journal.Journal, token)).IsTrue();
            _ = await Assert.That((await journal.Ledger.ReadCurrentOrDefaultAsync(token)).LastSnapshot?.Index).IsEqualTo(3);
            await SnapshotFileName.BuildPath(Dir, 1).WaitUntilAsync(static path => !File.Exists(path), Limit, TimeProvider.System, token);
            _ = await Assert.That(File.Exists(orphan)).IsFalse();
        }

        var restored = await new JournalReplayKit(Dir).RecoverAsync<StoredValue>(TimeProvider.System, token);
        _ = await Assert.That(restored.GetEntry(key, token)?.Value.Integer).IsEqualTo(3L);
    }

    private static Coordinator Create(StallableJournal journal, TaskCompletionSource stalled, ManualResetEventSlim release)
    {
        var writer = new SnapshotWriter(journal.Options.DataDir)
        {
            ObserveSync = (_, after) =>
            {
                if (!after && stalled.TrySetResult() && !release.Wait(Limit, CancellationToken.None))
                    throw new TimeoutException("Partition flush stayed blocked.");
            },
        };
        return Create(journal, writer);
    }

    private static Coordinator Create(StallableJournal journal, SnapshotWriter writer)
    {
        var capture = ISnapshotEntryCapture.Mock(MockBehavior.Strict);
        var dependencies = new CoordinatorDependencies(capture.Object, writer, journal.Ledger, "node", NoOpSnapshotTelemetry.Instance)
        {
            IncrementalExpiry = CacheExpiryAuthority.LocalClock,
        };
        var options = ServerJsonSerializer.Deserialize<TriggerOptions>("""{"minGapBetweenSnapshots":"00:00:00","snapshotEveryNOps":1}""")!;
        return new Coordinator(options, journal.Journal, dependencies, TimeProvider.System);
    }
}
