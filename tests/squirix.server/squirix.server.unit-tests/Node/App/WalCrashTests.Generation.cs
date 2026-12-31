using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

public sealed partial class WalCrashTests
{
    /// <summary>Fail each sync in process and reopen the image twice, with a durable append between starts.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task GenerationSyncFailures(CancellationToken token)
    {
        foreach (var name in Enum.GetNames<Stage>())
        {
            var stage = Enum.Parse<Stage>(name);
            if (stage is < Stage.PartitionSyncBefore or Stage.TornGenerationDirectory or Stage.TornGenerationSlot or > Stage.MirrorSyncAfter)
                continue;

            var data = Directory.CreateDirectory(Path.Join(Dir, name)).FullName;
            var failure = await NodeAsyncAssert.ThrowsAsync<IOException>(
                GenerationCrash.InterruptGenerationAsync(data, stage, true, token), TimeSpan.FromSeconds(30), TimeProvider.System, token);
            _ = await Assert.That(failure.Message).IsEqualTo($"Injected failure at {name}.");
            _ = await Assert.That(Directory.GetFiles(data, "snp-*.tmp")).IsEmpty();
            _ = await GenerationCrash.RestartGenerationAsync(data, stage, false, token);
            _ = await GenerationCrash.RestartGenerationAsync(data, stage, true, token);
        }
    }

    private static class GenerationCrash
    {
        internal static async Task InterruptGenerationAsync(string data, Stage stage, bool inject, CancellationToken token)
        {
            var options = new JournalReplayKit(data).Persistence;
            var covered = JournalPaths.BuildSegmentPath(data, 1);
            var replacement = BinaryJournalTestSegmentWriter.BuildPutRecord(3, "replacement", "new");
            replacement.EvictedKey = "victim";
            WalTestJournal.WriteSegment(
                covered,
                BinaryJournalTestSegmentWriter.BuildPutRecord(1, "anchor", "ack"),
                BinaryJournalTestSegmentWriter.BuildPutRecord(2, "victim", "old"),
                replacement);
            WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(data, 2), BinaryJournalTestSegmentWriter.BuildPutRecord(4, "tail", "suffix"));
            using var first = new SnapshotMerge(data, token);
            var basis = first.Build(1, null, 1, 2, null);
            var initial = GenerationState(1);
            using (var original = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance))
                await original.WriteAsync(initial, token);

            // Force a spill so failures exercise scratch cleanup even for a single replacement.
            using var merge = new SnapshotMerge(data, token, 1)
            {
                ObserveSync = (path, after) => InterruptAt(stage, FileStage(path, after), inject),
            };
            var candidate = merge.Build(2, initial.LastSnapshot, 2, 3, null);
            var victim = SnapshotRow.Create(CacheKey.Default("victim"), []).Number;
            var target = SnapshotRow.Create(CacheKey.Default("replacement"), []).Number;
            _ = await Assert.That(victim).IsNotEqualTo(target);
            _ = await Assert.That(candidate.Parts[target].Index).IsEqualTo(2);
            var next = GenerationState(2);
            if (stage == Stage.TornGenerationDirectory)
            {
                using var file = File.OpenHandle(candidate.Path, FileMode.Open, FileAccess.Write);
                RandomAccess.SetLength(file, RandomAccess.GetLength(file) / 2);
                RandomAccess.FlushToDisk(file);
                Park(stage);
            }

            if (stage == Stage.TornGenerationSlot)
            {
                TearManifest(data, next);
                Park(stage);
            }

            if (stage <= Stage.MirrorSyncAfter)
            {
                PublishSlots(data, next, stage, inject);
                throw new InvalidOperationException($"Missed sync {stage}.");
            }

            var path = stage is Stage.PartDeleteBefore or Stage.PartDeleteAfter ? basis.Resolve(victim) : covered;
            var retention = new InterruptedRetention(path, stage);
            using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance, null, retention);
            await ledger.WriteSnapshotAsync(next, token);
            await Task.Delay(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            throw new TimeoutException($"Missed retention {stage}.");
        }

        internal static async Task<string> RestartGenerationAsync(string data, Stage stage, bool second, CancellationToken token)
        {
            var selected = SlotFile.Read(Path.Join(data, Ledger.CurrentFileName)).State;
            var snapshot = await Assert.That(selected.LastSnapshot).IsNotNull();
            if (stage == Stage.PrimarySyncBefore)
                _ = await Assert.That(snapshot.Index is 1 or 2).IsTrue();
            else
                _ = await Assert.That(snapshot.Index).IsEqualTo(stage < Stage.PrimarySyncBefore ? 1 : 2);

            _ = await Assert.That(snapshot.LastAppliedSequence).IsEqualTo(Convert.ToUInt64(snapshot.Index + 1));
            if (!second)
                _ = await Assert.That(File.Exists(JournalPaths.BuildSegmentPath(data, 1))).IsEqualTo(stage != Stage.SegmentDeleteAfter);

            if (!second)
                await CheckInterruptionAsync(data, stage, token);

            SnapshotMerge.CleanupScratch(data);
            _ = await Assert.That(Directory.GetFiles(data, "snp-*.tmp")).IsEmpty();
            await CheckSelectedImageAsync(data, snapshot.Index, token);
            var kit = new JournalReplayKit(data);
            var (cache, plan) = await kit.RecoverWithPlanAsync(TimeProvider.System, CacheExpiryAuthority.LocalClock, token);
            await CheckReplayAsync(plan, snapshot, second, token);
            _ = await Assert.That(cache.GetEntry(CacheKey.Default("anchor"), token)?.Value).IsEqualTo("ack");
            _ = await Assert.That(cache.GetEntry(CacheKey.Default("victim"), token)).IsNull();
            _ = await Assert.That(cache.GetEntry(CacheKey.Default("replacement"), token)?.Value).IsEqualTo("new");
            _ = await Assert.That(cache.GetEntry(CacheKey.Default("tail"), token)?.Value).IsEqualTo("suffix");
            _ = await Assert.That(cache.GetEntry(CacheKey.Default("probe"), token)?.Value).IsEqualTo(second ? "restart" : null);
            await VerifySequenceAsync(kit, second, 5, token);
            return snapshot.Index.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        private static async Task CheckInterruptionAsync(string data, Stage stage, CancellationToken token)
        {
            if (stage is Stage.PartDeleteBefore or Stage.PartDeleteAfter)
            {
                var victim = SnapshotRow.Create(CacheKey.Default("victim"), []).Number;
                var obsolete = SnapshotGeneration.PartPath(SnapshotFileName.BuildPath(data, 1), victim);
                _ = await Assert.That(File.Exists(obsolete)).IsEqualTo(stage == Stage.PartDeleteBefore);
            }

            if (stage is not (Stage.TornGenerationDirectory or Stage.TornGenerationSlot))
                return;

            var candidate = SnapshotFileName.BuildPath(data, 2);
            var replacement = SnapshotRow.Create(CacheKey.Default("replacement"), []).Number;
            _ = await Assert.That(File.Exists(SnapshotGeneration.PartPath(candidate, replacement))).IsTrue();
            if (stage == Stage.TornGenerationSlot)
                await CheckSelectedImageAsync(data, 2, token);
            else
                _ = await Assert.That(new FileInfo(candidate).Length).IsLessThan(new FileInfo(SnapshotFileName.BuildPath(data, 1)).Length);
        }

        private static async Task CheckReplayAsync(WalRecovery plan, SnapshotRef snapshot, bool second, CancellationToken token)
        {
            _ = await Assert.That(plan.Cut).IsEqualTo(snapshot.LastAppliedSequence);
            using var records = plan.Replay(token).GetEnumerator();
            if (snapshot.Index == 1)
            {
                _ = await Assert.That(records.MoveNext()).IsTrue();
                _ = await Assert.That(records.Current.Sequence).IsEqualTo(3UL);
                _ = await Assert.That(records.Current.Key).IsEqualTo(CacheKey.Default("replacement"));
                _ = await Assert.That(records.Current.EvictedKey).IsEqualTo("victim");
            }

            _ = await Assert.That(records.MoveNext()).IsTrue();
            _ = await Assert.That(records.Current.Sequence).IsEqualTo(4UL);
            _ = await Assert.That(records.Current.Key).IsEqualTo(CacheKey.Default("tail"));
            if (second)
            {
                _ = await Assert.That(records.MoveNext()).IsTrue();
                _ = await Assert.That(records.Current.Sequence).IsEqualTo(5UL);
                _ = await Assert.That(records.Current.Key).IsEqualTo(CacheKey.Default("probe"));
            }

            _ = await Assert.That(records.MoveNext()).IsFalse();
        }

        private static async Task CheckSelectedImageAsync(string data, int index, CancellationToken token)
        {
            // A WAL-only fallback could hide a broken reference while segment one is still present.
            var path = SnapshotFileName.BuildPath(data, index);
            var image = await StoreFactory.CreateReader().LoadStrictAsync<string>(path, null, token);
            _ = await Assert.That(image.Entries.Count).IsEqualTo(2);
            _ = await Assert.That(image.Entries.Find(static row => string.Equals(row.Key.Key, "anchor", StringComparison.Ordinal)).Entry.Value).IsEqualTo("ack");
            var key = index == 1 ? "victim" : "replacement";
            _ = await Assert.That(image.Entries.Find(row => string.Equals(row.Key.Key, key, StringComparison.Ordinal)).Entry.Value).IsEqualTo(index == 1 ? "old" : "new");
        }

        private static Stage FileStage(string path, bool after) =>
            (Path.GetFileName(path).Contains(".part", StringComparison.Ordinal), path.EndsWith(".tmp", StringComparison.Ordinal), after) switch
            {
                (true, true, false) => Stage.PartitionSyncBefore,
                (true, true, true) => Stage.PartitionSyncAfter,
                (true, false, false) => Stage.PartitionRenameBeforeSync,
                (true, false, true) => Stage.PartitionRenameAfterSync,
                (false, true, false) => Stage.DirectorySyncBefore,
                (false, true, true) => Stage.DirectorySyncAfter,
                (false, false, false) => Stage.DirectoryRenameBeforeSync,
                (false, false, true) => Stage.DirectoryRenameAfterSync,
            };

        private static void PublishSlots(string data, State next, Stage stage, bool inject)
        {
            var mirror = false;
            using var writer = new SlotWriter(Path.Join(data, Ledger.CurrentFileName), after =>
            {
                var observed = (mirror, after) switch
                {
                    (false, false) => Stage.PrimarySyncBefore,
                    (false, true) => Stage.PrimarySyncAfter,
                    (true, false) => Stage.MirrorSyncBefore,
                    (true, true) => Stage.MirrorSyncAfter,
                };
                InterruptAt(stage, observed, inject);
            });
            _ = writer.Publish(next);
            mirror = true;
            writer.Mirror();
        }

        private static void InterruptAt(Stage expected, Stage observed, bool inject)
        {
            if (expected != observed)
                return;

            if (inject)
                throw new IOException($"Injected failure at {observed}.");

            Park(observed);
        }

        private static State GenerationState(int index) => new()
        {
            CurrentJournal = 2,
            NextSequence = 5,
            LastSnapshot = new SnapshotRef
            {
                Index = index,
                LastAppliedSequence = Convert.ToUInt64(index + 1),
                ReplayFromJournalSegment = index,
                CreatedUtc = DateTime.UtcNow,
            },
        };
    }
}
