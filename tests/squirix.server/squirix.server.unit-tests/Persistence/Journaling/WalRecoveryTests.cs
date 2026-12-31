using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>On-disk WAL recovery using a fresh ledger and writer at every restart.</summary>
public sealed class WalRecoveryTests : IsolatedStorageTestBase
{
    /// <summary>A roll, a torn tail and two restarts retain one contiguous prefix.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Resume(CancellationToken token)
    {
        await WriteAsync(110, 2, 1, 0, token);
        var path = JournalPaths.BuildSegmentPath(Dir, 2);
        var original = await File.ReadAllBytesAsync(path, token);
        await File.WriteAllBytesAsync(path, [.. original, 83, 66], token);
        await WriteAsync(4096, 1, 3, 1, token);
        await WriteAsync(4096, 1, 4, 0, token);

        using var ledger = CreateLedger();
        var state = await ledger.ReadCurrentOrDefaultAsync(token);
        _ = await Assert.That(state.CurrentJournal).IsEqualTo(2);
        var recovery = WalRecovery.Prepare(Dir, state, [], token);
        _ = await Assert.That(recovery.NextSequence).IsEqualTo(5UL);
        var sequences = Sequences(recovery, token);
        _ = await Assert.That(sequences.Count).IsEqualTo(4);
        for (var i = 0; i < sequences.Count; i++)
            _ = await Assert.That(sequences[i]).IsEqualTo(Convert.ToUInt64(i + 1));
    }

    /// <summary>Damage or unexpected data must never cause an implicit rollback.</summary>
    /// <param name="fault">Failure to inject.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments("sealed")]
    [Arguments("active")]
    [Arguments("legacy")]
    [Arguments("covered")]
    [Arguments("unpublished")]
    [Arguments("gap")]
    public async Task Refuse(string fault, CancellationToken token)
    {
        await WriteAsync(110, 2, 1, 0, token);
        var covered = string.Equals(fault, "covered", StringComparison.Ordinal);
        var first = covered || string.Equals(fault, "sealed", StringComparison.Ordinal) || string.Equals(fault, "gap", StringComparison.Ordinal);
        var path = JournalPaths.BuildSegmentPath(Dir, first ? 1 : 2);
        var bytes = await File.ReadAllBytesAsync(path, token);
        switch (fault)
        {
            case "sealed":
                bytes = bytes[..^1];
                break;
            case "covered":
            case "legacy":
                bytes[4] = 6;
                break;
            case "active":
                bytes[^1] ^= 1;
                break;
            case "gap":
                File.Delete(path);
                path = JournalPaths.BuildSegmentPath(Dir, 2);
                bytes = await File.ReadAllBytesAsync(path, token);
                break;
            default:
                path = JournalPaths.BuildSegmentPath(Dir, 3);
                break;
        }

        await File.WriteAllBytesAsync(path, bytes, token);
        using var ledger = CreateLedger();
        var state = covered
            ? new State { CurrentJournal = 2, NextSequence = 3, LastSnapshot = new SnapshotRef { Index = 1, LastAppliedSequence = 2, ReplayFromJournalSegment = 2 } }
            : await ledger.ReadCurrentOrDefaultAsync(token);
        var repairs = new List<JournalRepair>();
        var refused = false;
        try
        {
            _ = WalRecovery.Prepare(Dir, state, repairs, token);
        }
        catch (InvalidDataException)
        {
            refused = true;
        }

        _ = await Assert.That(refused).IsTrue();
        _ = await Assert.That(repairs.Count).IsEqualTo(0);
        _ = await Assert.That((await File.ReadAllBytesAsync(path, token)).AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>Replay begins after the durable snapshot even when the retained file includes older operations.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SnapshotFloor(CancellationToken token)
    {
        await WriteAsync(110, 2, 1, 0, token);
        await WriteAsync(4096, 1, 3, 0, token);
        using (var ledger = CreateLedger())
        {
            await ledger.WriteSnapshotAsync(
                new State
                {
                    CurrentJournal = 2,
                    NextSequence = 3,
                    LastSnapshot = new SnapshotRef { Index = 1, LastAppliedSequence = 2, ReplayFromJournalSegment = 2 },
                },
                token);
        }

        File.Delete(JournalPaths.BuildSegmentPath(Dir, 1));
        using var reopened = CreateLedger();
        var manifest = await reopened.ReadCurrentOrDefaultAsync(token);
        var recovery = WalRecovery.Prepare(Dir, manifest, [], token);
        var sequences = Sequences(recovery, token);
        _ = await Assert.That(sequences.Count).IsEqualTo(1);
        _ = await Assert.That(sequences[0]).IsEqualTo(3UL);
    }

    /// <summary>A crash before publication leaves at most a header charged exactly once on reuse.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Precreated(CancellationToken token)
    {
        await WriteAsync(110, 1, 1, 0, token);
        await File.WriteAllBytesAsync(JournalPaths.BuildSegmentPath(Dir, 2), [0x53, 0x4A, 0x52, 0x4E, 7], token);
        await WriteAsync(110, 1, 2, 0, token);
        using var ledger = CreateLedger();
        var state = await ledger.ReadCurrentOrDefaultAsync(token);
        _ = await Assert.That(state.CurrentJournal).IsEqualTo(2);
        _ = await Assert.That(state.NextSequence).IsEqualTo(2UL);
    }

    /// <summary>Retention frees the exact charge once even when no new mutations arrive.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Reclaim(CancellationToken token)
    {
        await WriteAsync(110, 2, 1, 0, token);
        using var ledger = CreateLedger();
        var state = await ledger.ReadCurrentOrDefaultAsync(token);
        var recovery = WalRecovery.Prepare(Dir, state, [], token);
        var queue = new WalReadyQueue(1, 4, 65536, 65536, 110, TimeProvider.System);
        var store = new WalSegmentStore(Dir, ledger, queue, recovery) { MaxSegments = 2 };
        using var file = JournalSegmentWriterFactory.Create();
        using var writer = new WalGroupWriter(queue, file, null, new WalFlushWindow(1, 512), 2, store);
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
        _ = await Assert.That(queue.Failure).IsNull();
        var before = queue.DiskBytes;
        var path = JournalPaths.BuildSegmentPath(Dir, 1);
        var deleted = new FileInfo(path).Length;
        File.Delete(path);
        ledger.CapacityResync.RecordDeleted(1, deleted);
        _ = writer.Step();
        _ = writer.Step();
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var admitted)).IsTrue();
        admitted!.Abort();
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(before - deleted);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(new FileInfo(JournalPaths.BuildSegmentPath(Dir, 2)).Length);
    }

    /// <summary>Failure to publish a roll leaves an empty reusable target and no acknowledged suffix.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RollPublicationFailure(CancellationToken token)
    {
        await WriteAsync(110, 1, 1, 0, token);
        var path = Path.Join(Dir, Ledger.CurrentFileName);
        using (var ledger = CreateLedger())
        {
            var state = await ledger.ReadCurrentOrDefaultAsync(token);
            var recovery = WalRecovery.Prepare(Dir, state, [], token);
            var queue = new WalReadyQueue(1, 4, 65536, 65536, 110, TimeProvider.System);
            var store = new WalSegmentStore(Dir, ledger, queue, recovery);
            using var file = JournalSegmentWriterFactory.Create();
            using var writer = new WalGroupWriter(queue, file, null, new WalFlushWindow(1, 512), 1, store);
            _ = Directory.CreateDirectory(path);
            _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var item)).IsTrue();
            item!.Publish([new JournalRecord { Operation = JournalOperationKind.Remove, Key = new CacheKey("n", "k") }]);
            queue.Close();
            writer.Run();
            var completion = item.Completion.AsTask();
            _ = await Assert.That(completion.IsFaulted).IsTrue();
            _ = await Assert.That(completion.Exception!.InnerException).IsSameReferenceAs(queue.Failure);
            _ = await Assert.That(store.Current).IsEqualTo(1);
            _ = await Assert.That(writer.WrittenThrough).IsEqualTo(1UL);
            _ = await Assert.That(writer.DurableThrough).IsEqualTo(1UL);
            _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
            _ = await Assert.That(File.Exists(JournalPaths.BuildSegmentPath(Dir, 2))).IsTrue();
        }

        Directory.Move(path, Path.Join(Dir, "blocked-manifest"));
        await WriteAsync(110, 1, 2, 0, token);
        await WriteAsync(4096, 1, 3, 0, token);
    }

    private static List<ulong> Sequences(WalRecovery recovery, CancellationToken token)
    {
        var sequences = new List<ulong>();
        foreach (var record in recovery.Replay(token))
            sequences.Add(record.Sequence);

        return sequences;
    }

    private Ledger CreateLedger() => new(new PersistenceOptions { DataDir = Dir }, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);

    private async Task WriteAsync(int segment, int count, ulong first, int expectedRepairs, CancellationToken token)
    {
        using var ledger = CreateLedger();
        var repairs = new List<JournalRepair>();
        var recovery = WalRecovery.Prepare(Dir, await ledger.ReadCurrentOrDefaultAsync(token), repairs, token);
        _ = await Assert.That(repairs.Count).IsEqualTo(expectedRepairs);
        _ = await Assert.That(recovery.NextSequence).IsEqualTo(first);
        var queue = new WalReadyQueue(1, 4, 65536, 65536, segment, TimeProvider.System);
        var store = new WalSegmentStore(Dir, ledger, queue, recovery);
        using var file = JournalSegmentWriterFactory.Create();
        using var writer = new WalGroupWriter(queue, file, null, new WalFlushWindow(1, 512), first - 1, store);
        var items = new List<WalReservation>();
        for (var i = 0; i < count; i++)
        {
            _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var item)).IsTrue();
            item!.Publish([new JournalRecord { Operation = JournalOperationKind.Remove, Key = new CacheKey("n", "k") }]);
            items.Add(item);
        }

        queue.Close();
        writer.Run();
        for (var i = 0; i < items.Count; i++)
            _ = await Assert.That(await items[i].Completion).IsEqualTo(first + Convert.ToUInt64(i));

        _ = await Assert.That(queue.DiskBytes).IsEqualTo(JournalReader.GetOnDiskSegmentStats(Dir).TotalBytes);
    }
}
