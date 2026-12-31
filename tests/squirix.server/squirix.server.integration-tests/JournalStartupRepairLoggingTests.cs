using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Testing;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>
/// Startup journal repairs are found while the journal opens. A real server start over a damaged segment must report them to the logger the host
/// registers, and must fail loudly, leaving the file untouched, when the damage is not provably safe to repair.
/// </summary>
public sealed class JournalStartupRepairLoggingTests : NodeIntegrationTestBase
{
    private const string CacheName = "default";
    private const int HeaderRestoredEventId = 1016;
    private const int TornTailTruncatedEventId = 1018;

    /// <summary>A damaged header together with a damaged first frame followed by data fails the node start and leaves the segment untouched.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartFailsOnUnrepairableSegment(CancellationToken cancellationToken)
    {
        const string scope = "journal-repair-fail";
        await using var cluster = await StartClusterAsync("node-a", Options(scope, true, null), cancellationToken);
        var node = cluster["node-a"];
        await WriteEntriesAsync(node, cancellationToken);
        await cluster.StopNodeAsync("node-a");
        var path = await ActiveSegmentPathAsync(node.DataDir, cancellationToken);
        var damaged = await File.ReadAllBytesAsync(path, cancellationToken);
        damaged[0] = 0x42;
        damaged[WalBlockHeader.Segment.Length + WalBlockHeader.Size] ^= 0xFF;
        await File.WriteAllBytesAsync(path, damaged, cancellationToken);

        var failure = await NodeAsyncAssert.ThrowsAnyAsync<InvalidDataException, ITestNodeHost>(
            cluster.StartNodeAsync("node-a", Options(scope, false, null), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(failure.Message).Contains(path, StringComparison.Ordinal);
        await JournalSegmentLeaseWait.WaitForReleasedAsync(node.DataDir, cancellationToken);
        var after = await File.ReadAllBytesAsync(path, cancellationToken);
        _ = await Assert.That(after.AsSpan().SequenceEqual(damaged)).IsTrue();
    }

    /// <summary>A damaged magic in front of intact frames is restored on startup, the restored header is logged, and no entry is lost.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartLogsRestoredHeader(CancellationToken cancellationToken)
    {
        const string scope = "journal-repair-header";
        await using var cluster = await StartClusterAsync("node-a", Options(scope, true, null), cancellationToken);
        var node = cluster["node-a"];
        await WriteEntriesAsync(node, cancellationToken);
        await cluster.StopNodeAsync("node-a");
        var path = await ActiveSegmentPathAsync(node.DataDir, cancellationToken);
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);
        bytes[0] = 0x42;
        bytes[1] = 0x41;
        bytes[2] = 0x44;
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);

        using var recorder = new RecordingLoggerProvider();
        var restarted = await cluster.StartNodeAsync("node-a", Options(scope, false, recorder), cancellationToken);

        var logged = recorder.Find(HeaderRestoredEventId);
        _ = await Assert.That(logged?.Level).IsEqualTo(ServerLogLevel.Warning);
        _ = await Assert.That(logged?.Message).Contains(path, StringComparison.Ordinal);
        await AssertEntriesReadableAsync(restarted, cancellationToken);
        await restarted.ShutdownAsync();
        await JournalSegmentLeaseWait.WaitForReleasedAsync(restarted.DataDir, cancellationToken);
        var repaired = await File.ReadAllBytesAsync(path, cancellationToken);
        _ = await Assert.That(HasValidHeader(repaired)).IsTrue();
    }

    /// <summary>A torn last frame is truncated on startup, the truncation is logged, and the earlier entries stay readable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartLogsTruncatedTornTail(CancellationToken cancellationToken)
    {
        const string scope = "journal-repair-tail";
        await using var cluster = await StartClusterAsync("node-a", Options(scope, true, null), cancellationToken);
        var node = cluster["node-a"];
        await WriteEntriesAsync(node, cancellationToken);
        await cluster.StopNodeAsync("node-a");
        var path = await ActiveSegmentPathAsync(node.DataDir, cancellationToken);
        var intact = await File.ReadAllBytesAsync(path, cancellationToken);
        byte[] torn = [.. intact, .. intact.AsSpan(WalBlockHeader.Segment.Length, 3)];
        await File.WriteAllBytesAsync(path, torn, cancellationToken);

        using var recorder = new RecordingLoggerProvider();
        var restarted = await cluster.StartNodeAsync("node-a", Options(scope, false, recorder), cancellationToken);

        var logged = recorder.Find(TornTailTruncatedEventId);
        _ = await Assert.That(logged?.Level).IsEqualTo(ServerLogLevel.Warning);
        _ = await Assert.That(logged?.Message).Contains(path, StringComparison.Ordinal);
        await AssertEntriesReadableAsync(restarted, cancellationToken);
        await restarted.ShutdownAsync();
        await JournalSegmentLeaseWait.WaitForReleasedAsync(restarted.DataDir, cancellationToken);
        _ = await Assert.That(new FileInfo(path).Length).IsEqualTo(intact.Length);
    }

    /// <summary>Restore one snapshot and its uncovered WAL suffix twice, with another append between restarts.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SnapshotAndWalSurviveTwoRestarts(CancellationToken token)
    {
        const string scope = "wal-snapshot-restart";
        var options = new IntegrationStartOptions
        {
            UsePersistence = true,
            ExtraScope = scope,
            ServicesConfigure = static services => _ = services.RemoveAll<TriggerOptions>().AddSingleton(
                new TriggerOptions { MinGapBetweenSnapshots = TimeSpan.FromHours(1), SnapshotEveryNOps = 1 }),
        };
        await using var cluster = await StartClusterAsync("node-a", options, token);
        var node = cluster["node-a"];
        var ledger = node.GetRequiredService<Ledger>();
        await PutAsync(node, 1, token);
        await SnapshotPublicationWait.WaitAsync(ledger, node.GetRequiredService<Coordinator>(), 0, TimeSpan.FromSeconds(30), token);
        var snapshot = (await ledger.ReadCurrentOrDefaultAsync(token)).LastSnapshot;
        _ = await Assert.That(snapshot?.LastAppliedSequence).IsEqualTo(1UL);
        await PutAsync(node, 2, token);
        for (var restart = 0; restart < 2; restart++)
        {
            await cluster.StopNodeAsync("node-a");
            node = await cluster.StartNodeAsync("node-a", Options(scope, false, null), token);
            await AssertEntriesReadableAsync(node, token);
            var state = await node.GetRequiredService<Ledger>().ReadCurrentOrDefaultAsync(token);
            _ = await Assert.That(state.LastSnapshot?.Index).IsEqualTo(snapshot!.Index);
            if (restart == 0)
                await PutAsync(node, 3, token);
        }

        var third = await node.GetCache<StoredValue>(CacheName).GetValueAsync(new CacheKey(CacheName, "repair-key-3"), token);
        _ = await Assert.That((third.Found, StoredValueProbe.Text(third.Value))).IsEqualTo((true, "value-3"));
    }

    private static async Task<string> ActiveSegmentPathAsync(string dataDir, CancellationToken cancellationToken)
    {
        await JournalSegmentLeaseWait.WaitForReleasedAsync(dataDir, cancellationToken);
        var persistence = new PersistenceOptions { DataDir = dataDir };
        using var ledger = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var manifest = await ledger.ReadCurrentOrDefaultAsync(cancellationToken);
        return PathKit.Combine(dataDir, $"{FilePrefixes.Journal}{NodeInvariantIndexStrings.FormatD6(manifest.CurrentJournal)}{FileExtensions.Journal}");
    }

    private static async Task AssertEntriesReadableAsync(ITestNodeHost node, CancellationToken cancellationToken)
    {
        var cache = node.GetCache<StoredValue>(CacheName);
        var first = await cache.GetValueAsync(new CacheKey(CacheName, "repair-key-1"), cancellationToken);
        var second = await cache.GetValueAsync(new CacheKey(CacheName, "repair-key-2"), cancellationToken);
        _ = await Assert.That((first.Found, StoredValueProbe.Text(first.Value))).IsEqualTo((true, "value-1"));
        _ = await Assert.That((second.Found, StoredValueProbe.Text(second.Value))).IsEqualTo((true, "value-2"));
    }

    private static bool HasValidHeader(byte[] segment)
    {
        var header = WalBlockHeader.Segment;
        return segment.AsSpan(0, header.Length).SequenceEqual(header);
    }

    private static IntegrationStartOptions Options(string scope, bool clean, RecordingLoggerProvider? recorder) => new()
    {
        UsePersistence = true,
        CleanTestDir = clean,
        ExtraScope = scope,
        ServicesConfigure = recorder == null ? null : recorder.Register,
    };

    private static async Task PutAsync(ITestNodeHost node, int index, CancellationToken token)
    {
        var entry = new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText($"value-{index}"), Version = index };
        await node.GetCache<StoredValue>(CacheName).SetEntryAsync(Guid.NewGuid().ToString("N"), new CacheKey(CacheName, $"repair-key-{index}"), entry, token);
    }

    private static async Task WriteEntriesAsync(ITestNodeHost node, CancellationToken cancellationToken)
    {
        for (var i = 1; i <= 2; i++)
            await PutAsync(node, i, cancellationToken);
    }
}
