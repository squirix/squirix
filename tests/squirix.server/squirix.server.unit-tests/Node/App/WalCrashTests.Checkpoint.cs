using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Node.App;

public sealed partial class WalCrashTests
{
    private static async Task InterruptCheckpointAsync(string data, Stage stage, CancellationToken token)
    {
        var options = new JournalReplayKit(data).Persistence;
        var covered = JournalPaths.BuildSegmentPath(data, 1);
        WalTestJournal.WriteSegment(
            covered,
            BinaryJournalTestSegmentWriter.BuildPutRecord(1, "anchor", "ack"),
            BinaryJournalTestSegmentWriter.BuildPutRecord(2, "victim", "old"));
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(data, 2), BinaryJournalTestSegmentWriter.BuildPutRecord(3, "tail", "suffix"));

        var entries = new List<(CacheKey Key, NodeCacheEntry<string> Entry)>
        {
            (CacheKey.Default("anchor"), new NodeCacheEntry<string>("ack")),
        };
        var writer = StoreFactory.CreateWriter(options);
        _ = await writer.WriteAsync(1, entries, [], token);
        using (var original = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance))
            await original.WriteAsync(Checkpoint(1), token);

        entries.Add((CacheKey.Default("victim"), new NodeCacheEntry<string>("old")));
        var snapshot = await writer.WriteAsync(2, entries, [], token);
        if (stage == Stage.PartialSnapshot)
        {
            // Reproduce the bytes left before the temporary generation can be renamed.
            var temp = Path.ChangeExtension(snapshot, FileExtensions.Temp);
            File.Move(snapshot, temp);
            using var file = File.OpenHandle(temp, FileMode.Open, FileAccess.Write);
            RandomAccess.SetLength(file, RandomAccess.GetLength(file) / 2);
            Park(stage);
        }

        var next = Checkpoint(2);
        if (stage == Stage.PartialManifest)
        {
            TearManifest(data, next);
            Park(stage);
        }

        var retention = new InterruptedRetention(covered, stage);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance, null, retention);
        await ledger.WriteSnapshotAsync(next, token);

        // Keep the ledger alive until the retention worker reaches the deletion barrier.
        await Task.Delay(TimeSpan.FromSeconds(10), TimeProvider.System, token);
        throw new TimeoutException($"Retention did not reach {stage}.");
    }

    private static void TearManifest(string data, State next)
    {
        var path = Path.Join(data, Ledger.CurrentFileName);
        var active = SlotFile.Read(path);
        Span<byte> bytes = stackalloc byte[SlotFormat.RecordSize];
        SlotFormat.Encode(bytes, next, active.Sequence + 1);
        using var file = File.OpenHandle(path, FileMode.Open, FileAccess.Write);
        RandomAccess.Write(file, bytes[..(bytes.Length / 2)], (1 - active.Slot) * SlotFormat.SlotSize);
    }

    private static State Checkpoint(int generation) => new()
    {
        CurrentJournal = 2,
        NextSequence = 4,
        LastSnapshot = new SnapshotRef
        {
            Index = generation,
            CreatedUtc = DateTime.UtcNow,
            LastAppliedSequence = Convert.ToUInt64(generation),
            ReplayFromJournalSegment = generation,
        },
    };

    private sealed class InterruptedRetention : IStorageFileOperations
    {
        private readonly string _covered;
        private readonly Stage _stage;

        internal InterruptedRetention(string covered, Stage stage)
        {
            _covered = covered;
            _stage = stage;
        }

        public bool PublishSnapshot(string tempPath, string finalPath) => throw new NotSupportedException();

        public bool TryDelete(string path)
        {
            var covered = string.Equals(path, _covered, StringComparison.Ordinal);
            if (covered && _stage is Stage.BeforeReclaim or Stage.PartDeleteBefore or Stage.SegmentDeleteBefore)
                Park(_stage);

            File.Delete(path);
            if (covered)
                Park(_stage);

            return true;
        }
    }
}
