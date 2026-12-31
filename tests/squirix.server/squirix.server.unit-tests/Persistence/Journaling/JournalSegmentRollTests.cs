using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Verifies journal segment roll happens before the frame that would overflow the active segment.</summary>
[Immutable]
public sealed class JournalSegmentRollTests : IsolatedStorageTestBase
{
    private const int FillPayloadSize = 8_192;
    private const int LargePayloadSize = 16_000;

    /// <summary>When the manifest cannot be published, the roll fails before the overflow frame is appended.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BlockedManifestRefusesOverflow(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        var overflowPayload = new byte[LargePayloadSize];
        Array.Fill(overflowPayload, Convert.ToByte('y'));
        var overflowKey = CacheKey.Default("overflow-key");
        var overflowFrameLen = FrameLength(overflowPayload, overflowKey);
        await FillSegmentOneForOverflowAsync(pipelined, overflowFrameLen, cancellationToken);

        var segmentOnePath = SegmentPath(Dir, 1);
        var bytesBefore = new FileInfo(segmentOnePath).Length;

        // A disposed ledger refuses every queued roll, so the journal-triggered roll fails.
        ledger.Dispose();
        var failed = journal.AppendPutAsync(overflowKey, overflowPayload, cancellationToken).AsTask();
        await failed.WaitUntilAsync(static t => t.IsCompleted, TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(failed.IsFaulted).IsTrue();
        _ = failed.Exception;

        await pipelined.WaitUntilAsync(static j => j.GetJournalThreadFailure() != null, TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsNotNull();
        _ = await Assert.That(new FileInfo(segmentOnePath).Length).IsEqualTo(bytesBefore);
        _ = await Assert.That(ContainsPutKey(Dir, 1, "overflow-key")).IsFalse();
        _ = await Assert.That(ContainsPutKey(Dir, 2, "overflow-key")).IsFalse();
    }

    /// <summary>Startup refuses a segment above the manifest journal that holds frames and leaves every segment untouched.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FramesAboveCurrentFailStartup(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var manifest = await manifestStore.ReadCurrentOrDefaultAsync(cancellationToken);
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 1), BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "current", "v"));
        var preexisting = BinaryJournalTestSegmentWriter.BuildPutRecord(100_000UL, "preexisting", "v");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 2), preexisting);
        var segmentOneBefore = await File.ReadAllBytesAsync(SegmentPath(Dir, 1), cancellationToken);
        var segmentTwoBefore = await File.ReadAllBytesAsync(SegmentPath(Dir, 2), cancellationToken);

        var failure = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (options, manifest, manifestStore),
            static state => _ = JournalCoordinatorFactory.PrepareHosted(state.options, state.manifest, [], CancellationToken.None));

        _ = await Assert.That(failure.Message).Contains("Unpublished WAL segment contains data", StringComparison.Ordinal);
        _ = await Assert.That(Convert.ToHexString(await File.ReadAllBytesAsync(SegmentPath(Dir, 1), cancellationToken))).IsEqualTo(Convert.ToHexString(segmentOneBefore));
        _ = await Assert.That(Convert.ToHexString(await File.ReadAllBytesAsync(SegmentPath(Dir, 2), cancellationToken))).IsEqualTo(Convert.ToHexString(segmentTwoBefore));
    }

    /// <summary>Orphaned roll-target temp files are deleted on startup.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OrphanRollTempDeletedOnStartup(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var tmpPath = JournalPaths.BuildRollTempPath(Dir, 5);
        await File.WriteAllBytesAsync(tmpPath, ReadOnlyMemory<byte>.Of(0x01, 0x02), cancellationToken);

        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);

        _ = await Assert.That(File.Exists(tmpPath)).IsFalse();
    }

    /// <summary>An overflow frame is written only after a successful roll, on the new journal segment file.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OverflowingAppendLandsOnNextRoll(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        var overflowPayload = new byte[LargePayloadSize];
        Array.Fill(overflowPayload, Convert.ToByte('y'));
        var overflowKey = CacheKey.Default("overflow-key");
        var overflowFrameLen = FrameLength(overflowPayload, overflowKey);
        await FillSegmentOneForOverflowAsync(pipelined, overflowFrameLen, cancellationToken);

        await journal.AppendPutAsync(overflowKey, overflowPayload, cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);

        await ledger.WaitUntilValueAsync(ConditionAsync, cancellationToken);

        _ = await Assert.That((await ledger.ReadCurrentOrDefaultAsync(cancellationToken)).CurrentJournal).IsEqualTo(2);
        _ = await Assert.That(ContainsPutKey(Dir, 1, "overflow-key")).IsFalse();
        _ = await Assert.That(ContainsPutKey(Dir, 2, "overflow-key")).IsTrue();
        return;

        static async ValueTask<bool> ConditionAsync(Ledger s, CancellationToken ct)
        {
            return (await s.ReadCurrentOrDefaultAsync(ct).ConfigureAwait(false)).CurrentJournal == 2;
        }
    }

    /// <summary>After a restart, a roll reuses a pre-created header-only target without double-counting it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartReusesPrecreatedRollTarget(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using (var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken))
        {
            var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;
            var overflowPayload = new byte[LargePayloadSize];
            Array.Fill(overflowPayload, Convert.ToByte('y'));
            var overflowFrameLen = FrameLength(overflowPayload, CacheKey.Default("overflow-key"));
            await FillSegmentOneForOverflowAsync(pipelined, overflowFrameLen, cancellationToken);
        }

        // Simulate the crash aftermath: a pre-created header-only segment 2 with the manifest still on 1.
        var segmentTwoPath = SegmentPath(Dir, 2);
        WriteHeaderOnlySegment(segmentTwoPath);

        await using var restarted = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var restartedPipelined = (await Assert.That(restarted).IsTypeOf<WalCoordinator>())!;
        _ = await Assert.That(restartedPipelined.CurrentSegmentIndex).IsEqualTo(1);

        var payload = new byte[LargePayloadSize];
        Array.Fill(payload, Convert.ToByte('y'));
        var key = CacheKey.Default("overflow-key");
        await restarted.AppendPutAsync(key, payload, cancellationToken);
        await restarted.AwaitDurabilityCommitAsync(cancellationToken);

        await ledger.WaitUntilValueAsync(RolledToTwoAsync, cancellationToken);

        _ = await Assert.That((await ledger.ReadCurrentOrDefaultAsync(cancellationToken)).CurrentJournal).IsEqualTo(2);
        _ = await Assert.That(restartedPipelined.CurrentSegmentIndex).IsEqualTo(2);
        _ = await Assert.That(ContainsPutKey(Dir, 2, "overflow-key")).IsTrue();

        // No double counting: in-memory totals match the on-disk layout.
        var (segmentCount, totalBytes) = JournalReader.GetOnDiskSegmentStats(Dir);
        _ = await Assert.That(segmentCount).IsEqualTo(2);
        _ = await Assert.That(JournalReader.GetOnDiskSegmentStats(Dir).SegmentCount).IsEqualTo(2);
        _ = await Assert.That(restartedPipelined.UsedBytes).IsEqualTo(totalBytes);
        _ = await Assert.That(Directory.GetFiles(Dir, "*.tmp")).IsEmpty();
        return;

        static async ValueTask<bool> RolledToTwoAsync(Ledger s, CancellationToken ct)
        {
            return (await s.ReadCurrentOrDefaultAsync(ct).ConfigureAwait(false)).CurrentJournal == 2;
        }
    }

    /// <summary>The roll target segment is created durably before the roll manifest is published.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RollPrecreatesSegmentBeforeManifest(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        var overflowPayload = new byte[LargePayloadSize];
        Array.Fill(overflowPayload, Convert.ToByte('y'));
        var overflowKey = CacheKey.Default("overflow-key");
        var overflowFrameLen = FrameLength(overflowPayload, overflowKey);
        await FillSegmentOneForOverflowAsync(pipelined, overflowFrameLen, cancellationToken);

        // A disposed ledger refuses every queued roll, so the journal-triggered roll fails.
        ledger.Dispose();
        var failed = journal.AppendPutAsync(overflowKey, overflowPayload, cancellationToken).AsTask();
        await failed.WaitUntilAsync(static t => t.IsCompleted, TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(failed.IsFaulted).IsTrue();
        _ = failed.Exception;

        await pipelined.WaitUntilAsync(static j => j.GetJournalThreadFailure() != null, TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsNotNull();

        // The manifest still advertises segment 1, but the roll already materialized segment 2.
        _ = await Assert.That(StoreTestSupport.ReadCurrentSelection(Dir).State.CurrentJournal).IsEqualTo(1);
        var segmentTwoPath = SegmentPath(Dir, 2);
        _ = await Assert.That(File.Exists(segmentTwoPath)).IsTrue();
        var header = await File.ReadAllBytesAsync(segmentTwoPath, cancellationToken);
        _ = await Assert.That(header.Length >= WalBlockHeader.Segment.Length).IsTrue();
        _ = await Assert.That(header.AsSpan(0, 4).SequenceEqual("SJRN"u8)).IsTrue();
        _ = await Assert.That(header[4]).IsEqualTo(WalBlockHeader.Segment[4]);
    }

    /// <summary>An unrecognized target must not be overwritten.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RollRefusesCorruptTargetHeader(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        var overflowPayload = new byte[LargePayloadSize];
        Array.Fill(overflowPayload, Convert.ToByte('y'));
        var overflowKey = CacheKey.Default("overflow-key");
        var overflowFrameLen = FrameLength(overflowPayload, overflowKey);
        await FillSegmentOneForOverflowAsync(pipelined, overflowFrameLen, cancellationToken);

        var path = SegmentPath(Dir, 2);
        var invalid = new byte[WalBlockHeader.Segment.Length];
        await File.WriteAllBytesAsync(path, invalid, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            journal.AppendPutAsync(overflowKey, overflowPayload, cancellationToken),
            TimeSpan.FromSeconds(15),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That((await ledger.ReadCurrentOrDefaultAsync(cancellationToken)).CurrentJournal).IsEqualTo(1);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsTypeOf<InvalidDataException>();

        // The failed append can complete before the writer releases its handle on the target.
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            pipelined.StopAsync(), TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(Convert.ToHexString(await File.ReadAllBytesAsync(path, cancellationToken))).IsEqualTo(Convert.ToHexString(invalid));
    }

    /// <summary>A roll completes a torn pre-created target and accounts for the complete segment.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RollReplacesTornPrecreatedTarget(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        var overflowPayload = new byte[LargePayloadSize];
        Array.Fill(overflowPayload, Convert.ToByte('y'));
        var overflowKey = CacheKey.Default("overflow-key");
        var overflowFrameLen = FrameLength(overflowPayload, overflowKey);
        await FillSegmentOneForOverflowAsync(pipelined, overflowFrameLen, cancellationToken);

        // Foreign torn leftover at the roll target (2 bytes, created after startup stats).
        await File.WriteAllBytesAsync(SegmentPath(Dir, 2), ReadOnlyMemory<byte>.Of(0x53, 0x4A), cancellationToken);

        await journal.AppendPutAsync(overflowKey, overflowPayload, cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);

        await manifestStore.WaitUntilValueAsync(RolledToTwoAsync, cancellationToken);

        _ = await Assert.That((await manifestStore.ReadCurrentOrDefaultAsync(cancellationToken)).CurrentJournal).IsEqualTo(2);
        _ = await Assert.That(ContainsPutKey(Dir, 2, "overflow-key")).IsTrue();
        var segmentTwoCopyPath = PathKit.Combine(PathKit.Combine(Dir, "torn-replaced-reader"), "seg2-copy.jsqx");
        _ = Directory.CreateDirectory(PathKit.Combine(Dir, "torn-replaced-reader"));
        File.Copy(SegmentPath(Dir, 2), segmentTwoCopyPath, true);
        var segmentTwo = await File.ReadAllBytesAsync(segmentTwoCopyPath, cancellationToken);
        _ = await Assert.That(segmentTwo.AsSpan(0, 4).SequenceEqual("SJRN"u8)).IsTrue();
        _ = await Assert.That(segmentTwo[4]).IsEqualTo(WalBlockHeader.Segment[4]);
        _ = await Assert.That(Directory.GetFiles(Dir, "*.tmp")).IsEmpty();

        var (_, totalBytes) = JournalReader.GetOnDiskSegmentStats(Dir);
        _ = await Assert.That(pipelined.UsedBytes).IsEqualTo(totalBytes);
        return;

        static async ValueTask<bool> RolledToTwoAsync(Ledger s, CancellationToken ct)
        {
            return (await s.ReadCurrentOrDefaultAsync(ct).ConfigureAwait(false)).CurrentJournal == 2;
        }
    }

    /// <summary>Startup creates a missing data directory instead of failing.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StartupCreatesMissingDataDir(CancellationToken cancellationToken)
    {
        var dataDir = PathKit.Combine(Dir, "auto-created");
        var options = CreateOptions(dataDir);
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        await journal.AppendPutAsync(CacheKey.Default("k"), new byte[] { 1, 2, 3 }, cancellationToken);
        await journal.AwaitDurabilityCommitAsync(cancellationToken);

        _ = await Assert.That(Directory.Exists(dataDir)).IsTrue();
        _ = await Assert.That(pipelined.CurrentSegmentIndex).IsEqualTo(1);
    }

    /// <summary>A torn pre-created roll target does not fail startup; it is repaired like the active segment.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TornPrecreatedTargetRepairedOnStartup(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var record = BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "k", "v");
        WalTestJournal.WriteSegment(JournalPaths.BuildSegmentPath(Dir, 1), record);
        await ledger.WriteAsync(new State { CurrentJournal = 1, NextSequence = 2, LastSnapshot = null }, cancellationToken);

        // Torn roll target: 3 bytes, shorter than a valid header.
        await File.WriteAllBytesAsync(SegmentPath(Dir, 2), ReadOnlyMemory<byte>.Of(0x53, 0x4A, 0x52), cancellationToken);

        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;
        _ = await Assert.That(journal.NextSequence).IsEqualTo(2UL);
        _ = await Assert.That(pipelined.CurrentSegmentIndex).IsEqualTo(1);

        var repaired = await File.ReadAllBytesAsync(SegmentPath(Dir, 2), cancellationToken);
        _ = await Assert.That(repaired.Length).IsEqualTo(WalBlockHeader.Segment.Length);
        _ = await Assert.That(repaired.AsSpan(0, 4).SequenceEqual("SJRN"u8)).IsTrue();
        _ = await Assert.That(repaired[4]).IsEqualTo(WalBlockHeader.Segment[4]);
    }

    /// <summary>An empty segment cannot replace previously published records.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EmptySegmentCannotRollBack(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await File.WriteAllBytesAsync(SegmentPath(Dir, 1), [], cancellationToken);
        await manifestStore.WriteAsync(new State { CurrentJournal = 1, NextSequence = 7 }, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            WalTestJournal.PrepareAsync(options, manifestStore, cancellationToken),
            TimeSpan.FromSeconds(15),
            TimeProvider.System,
            cancellationToken);
    }

    private static bool ContainsPutKey(string dataDir, int segmentIndex, string key)
    {
        var path = SegmentPath(dataDir, segmentIndex);
        if (!File.Exists(path))
            return false;

        var next = 1UL;
        for (var index = 1; index <= segmentIndex; index++)
        {
            using var stream = new WalInput(SegmentPath(dataDir, index));
            if (!WalBlockScanner.ReadSegmentHeader(stream))
                return false;

            while (WalBlockScanner.ReadNext(stream, next) is { } records)
            {
                next += Convert.ToUInt64(records.Length);
                if (index == segmentIndex && ContainsKey(records, key))
                    return true;
            }
        }

        return false;
    }

    private static bool ContainsKey(JournalRecord[] records, string key)
    {
        foreach (var record in records)
        {
            if (record.Operation is JournalOperationKind.Put && string.Equals(record.Key.Key, key, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    private static PersistenceOptions CreateOptions(string dataDir) => new()
    {
        DataDir = dataDir,
        JournalMaxSegmentMb = 1,
    };

    private static async Task FillSegmentOneForOverflowAsync(WalCoordinator journal, int overflowFrameLen, CancellationToken cancellationToken)
    {
        var fillPayload = new byte[FillPayloadSize];
        Array.Fill(fillPayload, Convert.ToByte('x'));
        var fillKey = CacheKey.Default("fill");
        var fillFrameLen = FrameLength(fillPayload, fillKey);
        const long maxBytes = 1024L * 1024L;

        for (var i = 0; i < 16_384 && journal.CurrentSegmentIndex == 1; i++)
        {
            if (journal.UsedBytes + overflowFrameLen > maxBytes)
                break;

            if (journal.UsedBytes + fillFrameLen > maxBytes)
                break;

            await journal.AppendPutAsync(fillKey, fillPayload, cancellationToken);
            await journal.AwaitDurabilityCommitAsync(cancellationToken);
        }

        _ = await Assert.That(journal.CurrentSegmentIndex).IsEqualTo(1);
        _ = await Assert.That(journal.UsedBytes + overflowFrameLen > maxBytes).IsTrue();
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

    private static string SegmentPath(string dir, int i) => PathKit.Combine(dir, $"{FilePrefixes.Journal}{NodeInvariantIndexStrings.FormatD6(i)}{FileExtensions.Journal}");

    private static void WriteHeaderOnlySegment(string path)
    {
        Span<byte> header = stackalloc byte[WalBlockHeader.Segment.Length];
        WalBlockHeader.Segment.CopyTo(header);
        using var handle = File.OpenHandle(path, FileMode.Create, FileAccess.Write);
        RandomAccess.Write(handle, header, 0);
    }
}
