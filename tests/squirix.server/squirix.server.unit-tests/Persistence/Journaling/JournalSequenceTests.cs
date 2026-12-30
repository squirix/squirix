using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Codec;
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

/// <summary>The journal sequence counter always names the next sequence to allocate, so frames stay contiguous and the snapshot watermark is the last applied frame.</summary>
[Immutable]
public sealed class JournalSequenceTests : IsolatedStorageTestBase
{
    /// <summary>A cut right after writes names the last frame as its watermark, and nothing is left above it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CutWatermarkIsLastFrame(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence();
        using var ledger = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        ulong watermark;
        ulong lastAllocated;
        await using (var journal = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
        {
            await AppendAsync(journal, "a", cancellationToken);
            await AppendAsync(journal, "b", cancellationToken);
            await AppendAsync(journal, "c", cancellationToken);
            watermark = await CutAsync(journal, cancellationToken);
            lastAllocated = journal.NextSequence - 1UL;
        }

        var sequences = ReadSequences(persistence.DataDir, await ledger.ReadCurrentOrDefaultAsync(cancellationToken), cancellationToken);
        _ = await Assert.That(watermark).IsEqualTo(3UL);
        _ = await Assert.That(watermark).IsEqualTo(sequences[^1]);
        _ = await Assert.That(lastAllocated).IsEqualTo(watermark);
    }

    /// <summary>The first frame of a fresh journal gets sequence one.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FreshJournalStartsAtOne(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence();
        using var ledger = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        ulong nextBefore;
        await using (var journal = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
        {
            nextBefore = journal.NextSequence;
            await AppendAsync(journal, "a", cancellationToken);
        }

        _ = await Assert.That(nextBefore).IsEqualTo(1UL);
        _ = await Assert.That(Join(ReadSequences(persistence.DataDir, await ledger.ReadCurrentOrDefaultAsync(cancellationToken), cancellationToken))).IsEqualTo("1");
    }

    /// <summary>A restart after a roll whose new segment is still empty continues above the highest frame on disk.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartAfterRollWithEmptySegment(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence();
        using var ledger = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using (var first = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
        {
            await AppendAsync(first, "a", cancellationToken);
            await AppendAsync(first, "b", cancellationToken);
            await AppendAsync(first, "c", cancellationToken);
        }

        using (var segment = File.OpenHandle(JournalPaths.BuildSegmentPath(Dir, 2), FileMode.CreateNew, FileAccess.Write))
            RandomAccess.Write(segment, WalBlockHeader.Segment, 0);
        await ledger.WriteAsync(new State { CurrentJournal = 2, NextSequence = 4 }, cancellationToken);

        await using (var journal = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
        {
            _ = await Assert.That(journal.NextSequence).IsEqualTo(4UL);
            await AppendAsync(journal, "d", cancellationToken);
        }

        var sequences = ReadSequences(persistence.DataDir, await ledger.ReadCurrentOrDefaultAsync(cancellationToken), cancellationToken);
        _ = await Assert.That(sequences[^1]).IsEqualTo(4UL);
    }

    /// <summary>The first frame after a restart gets the highest recovered sequence plus one, leaving no gap.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartLeavesNoGap(CancellationToken cancellationToken)
    {
        var persistence = NewPersistence();
        using var ledger = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using (var first = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
        {
            await AppendAsync(first, "a", cancellationToken);
            await AppendAsync(first, "b", cancellationToken);
        }

        await using (var second = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
            await AppendAsync(second, "c", cancellationToken);

        _ = await Assert.That(Join(ReadSequences(persistence.DataDir, await ledger.ReadCurrentOrDefaultAsync(cancellationToken), cancellationToken))).IsEqualTo("1,2,3");
    }

    /// <summary>
    /// Restoring a snapshot at the cut watermark replays no frame: the snapshot deliberately lacks the key of the watermark frame, so any
    /// replay of that frame would bring the key back.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestoreAtWatermarkReplaysNothing(CancellationToken cancellationToken)
    {
        ulong watermark;
        var persistence = NewPersistence();
        using var ledger = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using (var journal = await WalTestJournal.OpenAsync(persistence, ledger, TimeProvider.System, cancellationToken))
        {
            await AppendAsync(journal, "a", cancellationToken);
            await AppendAsync(journal, "b", cancellationToken);
            watermark = await CutAsync(journal, cancellationToken);
        }

        _ = await Assert.That(watermark).IsEqualTo(2UL);
        var snapshot = StallableJournal.Describe([CacheKey.Default("a").ToString()]);
        _ = await Assert.That(Restore(watermark, cancellationToken)).IsEqualTo(snapshot);
        _ = await Assert.That(Restore(watermark - 1UL, cancellationToken))
            .IsEqualTo(StallableJournal.Describe([CacheKey.Default("a").ToString(), CacheKey.Default("b").ToString()]));
    }

    private static async Task AppendAsync(WalCoordinator journal, string key, CancellationToken cancellationToken)
    {
        await journal.AppendPutUnderGateAsync(CacheKey.Default(key), JournalEntryPayloadKit.EncodePut(key), cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);
    }

    private static ValueTask<ulong> CutAsync(WalCoordinator journal, CancellationToken cancellationToken) => journal.ExecuteSnapshotCutAsync(
        0,
        static (_, sequence, _) => ValueTask.FromResult(sequence),
        static (_, sequence, _, _) => ValueTask.FromResult(sequence),
        cancellationToken);

    private static string Join(List<ulong> sequences)
    {
        var builder = new StringBuilder();
        foreach (var sequence in CollectionsMarshal.AsSpan(sequences))
        {
            if (builder.Length > 0)
                _ = builder.Append(',');

            _ = builder.Append(sequence);
        }

        return builder.ToString();
    }

    private static List<ulong> ReadSequences(string dataDir, State manifest, CancellationToken cancellationToken)
    {
        var sequences = new List<ulong>();
        var recovery = WalRecovery.Prepare(dataDir, manifest, [], cancellationToken);
        foreach (var record in recovery.Replay(cancellationToken))
            sequences.Add(record.Sequence);

        return sequences;
    }

    private string Restore(ulong watermark, CancellationToken token)
    {
        var manifest = new State
        {
            LastSnapshot = new SnapshotRef { Index = 1, LastAppliedSequence = watermark, ReplayFromJournalSegment = 1 },
        };
        var keys = new HashSet<string>(StringComparer.Ordinal) { CacheKey.Default("a").ToString() };
        foreach (var record in WalRecovery.Prepare(Dir, manifest, [], token).Replay(token))
            _ = keys.Add(record.Key.ToString());

        return StallableJournal.Describe(keys);
    }

    private PersistenceOptions NewPersistence() => new()
    {
        DataDir = Dir,
        JournalMaxSegmentMb = 16,
    };
}
