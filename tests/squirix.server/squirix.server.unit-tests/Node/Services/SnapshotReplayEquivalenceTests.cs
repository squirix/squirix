using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Node.App;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Compare a real fenced image and its suffix with recovery from the identical WAL alone.</summary>
public sealed class SnapshotReplayEquivalenceTests : IsolatedStorageTestBase
{
    private static readonly CacheKey Anchor = new("bounded", "anchor");
    private static readonly CacheKey Incoming = new("bounded", "incoming");
    private static readonly CacheKey Expiring = new("ttl", "anchor");
    private static readonly CacheKey Moved = new("transfer", "moved");
    private static readonly CacheKey Removed = new("clear", "first");
    private static readonly CacheKey Remaining = new("clear", "second");

    /// <summary>Check the exact cut and a later restart for each expiry authority.</summary>
    /// <param name="committed">Keep deadlines until a committed removal.</param>
    /// <param name="suffix">Append mutations after the snapshot.</param>
    /// <param name="incremental">Use the WAL merge instead of live capture.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false, false, false)]
    [Arguments(false, false, true)]
    [Arguments(false, true, false)]
    [Arguments(false, true, true)]
    [Arguments(true, false, false)]
    [Arguments(true, false, true)]
    [Arguments(true, true, false)]
    [Arguments(true, true, true)]
    public async Task SameHistory(bool committed, bool suffix, bool incremental, CancellationToken token)
    {
        using var walOnly = new TempDirectory("wal-only");
        var clock = JournalReplayKit.CreateRestartClock();
        var expiry = committed ? CacheExpiryAuthority.CommittedRecords : CacheExpiryAuthority.LocalClock;
        var owner = CreateOwner(clock, committed);
        var expected = new Dictionary<CacheKey, NodeCacheEntry<StoredValue>>();
        await using (var journal = await StallableJournal.CreateAsync(Dir, clock, token))
        {
            var options = ServerJsonSerializer.Deserialize<TriggerOptions>("""{"minGapBetweenSnapshots":"00:00:00","snapshotEveryNOps":1}""")!;
            var dependencies = new CoordinatorDependencies(
                new CacheSnapshotCapture(owner, expiry),
                StoreFactory.CreateWriter(journal.Options),
                journal.Ledger,
                "node",
                NoOpSnapshotTelemetry.Instance)
            {
                IncrementalExpiry = incremental ? expiry : null,
            };
            var snapshots = new Coordinator(options, journal.Journal, dependencies, clock);
            var cache = CapacityWriteTests.Writes(journal.Journal, owner);
            await WritePrefixAsync(cache, expected, clock, token);
            clock.Advance(TimeSpan.FromSeconds(2));
            if (!committed)
                _ = expected.Remove(Expiring);

            await CheckEntriesAsync(owner, expected, token);
            _ = await Assert.That(await snapshots.SnapshotAsync(journal.Journal, token)).IsTrue();
            await CheckImageAsync(journal, expected, token);
            if (suffix)
                await WriteSuffixAsync(cache, expected, token);
            await CheckEntriesAsync(owner, expected, token);
        }

        File.Copy(JournalPaths.BuildSegmentPath(Dir, 1), JournalPaths.BuildSegmentPath(walOnly, 1));
        var full = new JournalReplayKit(walOnly);
        _ = await Assert.That(full.CountJournalRecords(token)).IsEqualTo(suffix ? 14 : 10);
        var replayed = await full.RecoverIntoAsync(CreateOwner(clock, committed), clock, expiry, token);
        await CheckEntriesAsync(replayed, expected, token);
        var restored = await new JournalReplayKit(Dir).RecoverIntoAsync(CreateOwner(clock, committed), clock, expiry, token);
        await CheckEntriesAsync(restored, expected, token);
    }

    /// <summary>Force every effect through the external merge, then retain only the selected partition versions.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReusesUnchangedPartitionsAfterSpill(CancellationToken token)
    {
        var clock = JournalReplayKit.CreateRestartClock();
        var expected = new Dictionary<CacheKey, NodeCacheEntry<StoredValue>>();
        await using (var journal = await StallableJournal.CreateAsync(Dir, clock, token))
        {
            var cache = CapacityWriteTests.Writes(journal.Journal, CreateOwner(clock, false));
            await WritePrefixAsync(cache, expected, clock, token);
            using var first = new SnapshotMerge(Dir, token, 1);
            var basis = first.Build(1, null, 1, 10, clock.GetUtcNow().UtcDateTime);
            var state = StateFor(1, 10);
            await journal.Ledger.WriteSnapshotAsync(state, token);
            var moved = SnapshotRow.Create(Moved, []).Number;
            var expiring = SnapshotRow.Create(Expiring, []).Number;
            var anchor = SnapshotRow.Create(Anchor, []).Number;
            await WriteSuffixAsync(cache, expected, token);
            clock.Advance(TimeSpan.FromSeconds(2));
            _ = expected.Remove(Expiring);

            using (journal.Ledger.PinGeneration())
            {
                using var second = new SnapshotMerge(Dir, token, 1);
                var updated = second.Build(2, state.LastSnapshot, 1, 14, clock.GetUtcNow().UtcDateTime);
                _ = await Assert.That(updated.Parts[moved].Index).IsEqualTo(1);
                _ = await Assert.That(updated.Parts[anchor].Index).IsEqualTo(2);
                _ = await Assert.That(updated.Parts[expiring].Index).IsNotEqualTo(1);
                await journal.Ledger.WriteSnapshotAsync(StateFor(2, 14), token);
                _ = await Assert.That(File.Exists(basis.Path)).IsTrue();
                _ = await Assert.That(File.Exists(basis.Resolve(anchor))).IsTrue();
            }

            await basis.Path.WaitUntilAsync(static path => !File.Exists(path), TimeSpan.FromSeconds(30), TimeProvider.System, token);
            _ = await Assert.That(File.Exists(basis.Resolve(anchor))).IsFalse();
            _ = await Assert.That(File.Exists(basis.Resolve(moved))).IsTrue();
        }

        _ = await Assert.That(Directory.GetFiles(Dir, "snp-merge-*.tmp")).IsEmpty();
        var restored = await new JournalReplayKit(Dir).RecoverIntoAsync(CreateOwner(clock, false), clock, CacheExpiryAuthority.LocalClock, token);
        await CheckEntriesAsync(restored, expected, token);
    }

    /// <summary>A later live write cannot enter the selected prefix, even when it is in the same file.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PrefixStopsBeforeLaterOverwrite(CancellationToken token)
    {
        var clock = JournalReplayKit.CreateRestartClock();
        await using var journal = await StallableJournal.CreateAsync(Dir, clock, token);
        var cache = CapacityWriteTests.Writes(journal.Journal, CreateOwner(clock, false));
        var first = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42), 5);
        await cache.SetEntryAsync(string.Empty, Anchor, first, token);
        await CapacityWriteTests.PutAsync(cache, Anchor, 99, token);
        using var merge = new SnapshotMerge(Dir, token);
        var generation = merge.Build(1, null, 1, 1, null);
        var image = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(generation.Path, null, token);
        _ = await Assert.That(image.Entries.Count).IsEqualTo(1);
        await CheckEntryAsync(image.Entries[0].Entry, first);
    }

    /// <summary>Reject checksum damage and recover an interrupted replacement using the prior ledger and its suffix.</summary>
    /// <param name="damageDirectory">Damage the directory or a referenced partition.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RejectsDamagedUnpublishedGeneration(bool damageDirectory, CancellationToken token)
    {
        var clock = JournalReplayKit.CreateRestartClock();
        var expected = new Dictionary<CacheKey, NodeCacheEntry<StoredValue>>();
        await using (var journal = await StallableJournal.CreateAsync(Dir, clock, token))
        {
            var cache = CapacityWriteTests.Writes(journal.Journal, CreateOwner(clock, false));
            await WritePrefixAsync(cache, expected, clock, token);
            using var first = new SnapshotMerge(Dir, token);
            _ = first.Build(1, null, 1, 10, clock.GetUtcNow().UtcDateTime);
            var state = StateFor(1, 10);
            await journal.Ledger.WriteSnapshotAsync(state, token);
            await WriteSuffixAsync(cache, expected, token);
            using var second = new SnapshotMerge(Dir, token);
            var candidate = second.Build(2, state.LastSnapshot, 1, 14, clock.GetUtcNow().UtcDateTime);
            var path = damageDirectory ? candidate.Path : candidate.Resolve(SnapshotRow.Create(Anchor, []).Number);
            DamageLastByte(path);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
                LoadImageAsync(candidate.Path, token), TimeSpan.FromSeconds(30), TimeProvider.System, token);
        }

        var restored = await new JournalReplayKit(Dir).RecoverIntoAsync(CreateOwner(clock, false), clock, CacheExpiryAuthority.LocalClock, token);
        await CheckEntriesAsync(restored, expected, token);
    }

    /// <summary>Crash cleanup recognizes staging names only.</summary>
    [Test]
    public async Task PreservesFinalAndUnrelatedFiles()
    {
        var final = SnapshotFileName.BuildPath(Dir, 1);
        var part = SnapshotGeneration.PartPath(final, 3);
        var scratch = Path.Join(Dir, "snp-merge-d2313a796a5c4b1d91232fb0d4b81d34.tmp");
        var unrelated = Path.Join(Dir, "snp-merge-notes.tmp");
        foreach (var path in new[] { final, part, scratch, unrelated, final + ".tmp", part + ".tmp" })
            FileKit.WriteAllText(path, "test");

        SnapshotMerge.CleanupScratch(Dir);
        _ = await Assert.That(File.Exists(final)).IsTrue();
        _ = await Assert.That(File.Exists(part)).IsTrue();
        _ = await Assert.That(File.Exists(unrelated)).IsTrue();
        _ = await Assert.That(File.Exists(scratch)).IsFalse();
        _ = await Assert.That(File.Exists(final + ".tmp")).IsFalse();
        _ = await Assert.That(File.Exists(part + ".tmp")).IsFalse();
    }

    private static void DamageLastByte(string path)
    {
        using var file = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite);
        var position = RandomAccess.GetLength(file) - 1;
        Span<byte> last = stackalloc byte[1];
        _ = RandomAccess.Read(file, last, position);
        last[0] ^= 1;
        RandomAccess.Write(file, last, position);
    }

    private static async Task LoadImageAsync(string path, CancellationToken token) =>
        _ = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(path, null, token);

    private static State StateFor(int index, ulong through) => new()
    {
        LastSnapshot = new SnapshotRef { Index = index, LastAppliedSequence = through, CreatedUtc = JournalReplayKit.WriteEpoch.UtcDateTime },
        NextSequence = through + 1,
    };

    private static ICacheOwner<StoredValue> CreateOwner(TimeProvider clock, bool committed) =>
        TestCache.CreateStoredValue(clock, capacity: 2, policy: EvictionPolicyType.Lfu, committedRecords: committed);

    private static async Task WritePrefixAsync(
        JournalLoggingCacheDecorator<StoredValue> cache,
        Dictionary<CacheKey, NodeCacheEntry<StoredValue>> expected,
        FakeTimeProvider clock,
        CancellationToken token)
    {
        var victim = new CacheKey("bounded", "victim");
        var rejected = new CacheKey("bounded", "rejected");
        expected[Anchor] = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(1), 11);
        expected[Incoming] = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(3), 13);
        await cache.SetEntryAsync(string.Empty, Anchor, expected[Anchor], token);
        await CapacityWriteTests.PutAsync(cache, victim, 2, token);
        _ = await Assert.That((await cache.GetValueAsync(Anchor, token)).Found).IsTrue();
        await cache.SetEntryAsync(string.Empty, Incoming, expected[Incoming], token);
        _ = await Assert.That((await cache.GetValueAsync(Incoming, token)).Found).IsTrue();
        await CapacityWriteTests.PutAsync(cache, rejected, 4, token);

        var now = clock.GetUtcNow().UtcDateTime;
        await CapacityWriteTests.PutAsync(cache, Expiring, 5, token);
        expected[Expiring] = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(6), 16, now.AddSeconds(1));
        await cache.SetEntryAsync(string.Empty, Expiring, expected[Expiring], token);
        var source = new ReplicaEntryOrigin(new Guid(0x0cbeed3d, 0x0121, 0x4275, 0x92, 0x1c, 0x25, 0x19, 0xb4, 0x0a, 0xee, 0x8a), 7);
        var target = new ReplicaEntryOrigin(new Guid(0x0cbeed3d, 0x0121, 0x4275, 0x92, 0x1c, 0x25, 0x19, 0xb4, 0x0a, 0xee, 0x8b), 9);
        var tags = new Dictionary<string, string>(StringComparer.Ordinal) { ["label"] = "東京" }.ToFrozenDictionary(StringComparer.Ordinal);
        var moved = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary([0, 255, 7]), 17, now.AddHours(1), tags: tags);
        expected[Moved] = moved.WithReplicaOrigin(in source).MoveToReplica(in target);
        await cache.SetEntryAsync(string.Empty, Moved, expected[Moved], token);

        await CapacityWriteTests.PutAsync(cache, Removed, 8, token);
        expected[Remaining] = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(9));
        await cache.SetEntryAsync(string.Empty, Remaining, expected[Remaining], token);
        _ = await Assert.That(await cache.RemoveAsync(string.Empty, Removed, token)).IsTrue();
    }

    private static async Task WriteSuffixAsync(
        JournalLoggingCacheDecorator<StoredValue> cache,
        Dictionary<CacheKey, NodeCacheEntry<StoredValue>> expected,
        CancellationToken token)
    {
        _ = await Assert.That(await cache.RemoveAsync(string.Empty, Remaining, token)).IsTrue();
        _ = expected.Remove(Remaining);
        _ = await Assert.That(await cache.RemoveAsync(string.Empty, Incoming, token)).IsTrue();
        _ = expected.Remove(Incoming);
        expected[Anchor] = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(12), 21);
        await cache.SetEntryAsync(string.Empty, Anchor, expected[Anchor], token);
        expected[Removed] = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(13), 22);
        await cache.SetEntryAsync(string.Empty, Removed, expected[Removed], token);
    }

    private static async Task CheckImageAsync(
        StallableJournal journal,
        Dictionary<CacheKey, NodeCacheEntry<StoredValue>> expected,
        CancellationToken token)
    {
        var state = await journal.Ledger.ReadCurrentOrDefaultAsync(token);
        var snapshot = await Assert.That(state.LastSnapshot).IsNotNull();
        _ = await Assert.That(snapshot.LastAppliedSequence).IsEqualTo(10UL);
        _ = await Assert.That(snapshot.ReplayFromJournalSegment).IsEqualTo(1);
        var path = SnapshotFileName.BuildPath(journal.Options.DataDir, snapshot.Index);
        var image = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(path, null, token);
        _ = await Assert.That(image.IdempotencyRecords.Count).IsEqualTo(0);
        var seen = new HashSet<CacheKey>();
        foreach (var (key, entry) in image.Entries)
        {
            _ = await Assert.That(seen.Add(key)).IsTrue();
            await CheckEntryAsync(entry, expected[key]);
        }

        _ = await Assert.That(seen.Count).IsEqualTo(expected.Count);
    }

    private static async Task CheckEntriesAsync(
        ICacheOwner<StoredValue> owner,
        Dictionary<CacheKey, NodeCacheEntry<StoredValue>> expected,
        CancellationToken token)
    {
        var seen = new HashSet<CacheKey>();
        await foreach (var (key, entry) in owner.EnumerateLiveAsync(token))
        {
            _ = await Assert.That(seen.Add(key)).IsTrue();
            await CheckEntryAsync(entry, expected[key]);
        }

        _ = await Assert.That(seen.Count).IsEqualTo(expected.Count);
    }

    private static async Task CheckEntryAsync(NodeCacheEntry<StoredValue> actual, NodeCacheEntry<StoredValue> expected)
    {
        _ = await Assert.That(actual.Version).IsEqualTo(expected.Version);
        _ = await Assert.That(actual.ExpiresUtc).IsEqualTo(expected.ExpiresUtc);
        _ = await Assert.That(actual.ReplicaOrigin).IsEqualTo(expected.ReplicaOrigin);
        _ = await Assert.That(actual.InheritedVersion).IsEqualTo(expected.InheritedVersion);
        _ = await Assert.That(JournalEntryPayloadKit.Encode(actual).AsSpan().SequenceEqual(JournalEntryPayloadKit.Encode(expected))).IsTrue();
    }
}
