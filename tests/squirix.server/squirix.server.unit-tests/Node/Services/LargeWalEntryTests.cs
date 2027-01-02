using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Ownership and snapshot compatibility for single-record WAL blocks.</summary>
public sealed class LargeWalEntryTests : IsolatedStorageTestBase
{
    /// <summary>A large value can outlive replay without a copy and survives a snapshot spill.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReplayAndMerge(CancellationToken token)
    {
        var key = new CacheKey("é", "large");
        var data = new byte[PreparedWalBlock.MaxGroupBytes + 1];
        data[0] = 42;
        data[^1] = 77;
        var expiry = DateTime.UnixEpoch.AddDays(1);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(data), 7, expiry);
        var segment = await EncodeAsync(key, entry);
        await File.WriteAllBytesAsync(JournalPaths.BuildSegmentPath(Dir, 1), segment, token);
        var recovery = WalRecovery.Prepare(Dir, new State(), [], token);
        using var records = recovery.Replay(token).GetEnumerator();
        _ = await Assert.That(records.MoveNext()).IsTrue();
        var bytes = records.Current.PutEntryBytes;
        var frame = WalRecovery.DedicatedFrame(bytes);
        _ = await Assert.That(frame).IsNotNull();
        _ = await Assert.That(JournalEntryPayload.TryDecode<StoredValue>(bytes.Span, out var decoded, out var read, frame)).IsTrue();
        _ = await Assert.That(read).IsEqualTo(bytes.Length);
        _ = await Assert.That(records.MoveNext()).IsFalse();
        _ = await Assert.That(ReferenceEquals(decoded!.Value.RawBits().Payload, frame)).IsTrue();
        _ = await Assert.That(decoded.Value.Memory.Span.SequenceEqual(data)).IsTrue();

        using var merge = new SnapshotMerge(Dir, token);
        var before = GC.GetAllocatedBytesForCurrentThread();
        var generation = merge.Build(1, null, 1, 1, null);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // Reading the completed scratch row needs one array. Streaming the WAL must not add another.
        _ = await Assert.That(allocated).IsLessThan(2L * data.Length);
        _ = await Assert.That(merge.PeakBatchBytes).IsGreaterThanOrEqualTo(Convert.ToInt64(bytes.Length));
        var image = await StoreFactory.CreateReader().LoadStrictAsync<StoredValue>(generation.Path, null, token);
        _ = await Assert.That(image.Entries.Count).IsEqualTo(1);
        var (actualKey, actual) = image.Entries[0];
        _ = await Assert.That(actualKey).IsEqualTo(key);
        _ = await Assert.That(actual.Version).IsEqualTo(entry.Version);
        _ = await Assert.That(actual.ExpiresUtc).IsEqualTo(expiry);
        _ = await Assert.That(actual.Value.Memory.Span.SequenceEqual(data)).IsTrue();
    }

    /// <summary>Splitting the key and payload preserves the exact partition bytes, checksum and expiry.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task IdenticalPartition(CancellationToken token)
    {
        var key = new CacheKey("é", "k😀");
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary([1, 2, 3]), 7, DateTime.UnixEpoch);
        var payload = JournalEntryPayloadKit.Encode(entry);
        _ = await Assert.That(WalRecovery.DedicatedFrame(payload)).IsNull();
        await using var stream = new MemoryStream(payload);
        using var input = new WalInput(stream) { Position = 1 };
        var source = new WalEntryReader(input, payload.AsMemory(0, 1), payload.Length - 1, 0);
        var split = SnapshotRow.Create(key, [], source);
        var contiguous = SnapshotRow.Create(key, payload);
        _ = await Assert.That(split.Head.Length).IsEqualTo(contiguous.Length - payload.Length);
        _ = await Assert.That(split.CompareTo(contiguous)).IsZero();
        var first = Path.Join(Dir, "first");
        var second = Path.Join(Dir, "second");
        var scratch = Path.Join(Dir, "scratch");
        var metadata = SnapshotRun.Write(scratch, [split], 0, -1, token);
        var expected = SnapshotRun.Write(first, [contiguous], 1, -1, token);
        var actual = SnapshotRun.Write(second, SnapshotRun.Read(scratch, metadata, token), 1, -1, token);
        _ = await Assert.That(actual).IsEqualTo(expected);
        var original = await File.ReadAllBytesAsync(first, token);
        var result = await File.ReadAllBytesAsync(second, token);
        _ = await Assert.That(result.AsSpan().SequenceEqual(original)).IsTrue();
    }

    /// <summary>Invalid WAL bytes must never publish a partition, even after a streamed spill.</summary>
    /// <param name="truncate">Remove a trailer byte instead of damaging the last payload byte.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task InvalidSpill(bool truncate, CancellationToken token)
    {
        var value = StoredValue.FromBinary(new byte[PreparedWalBlock.MaxGroupBytes + 1]);
        var segment = await EncodeAsync(CacheKey.Default("large"), new NodeCacheEntry<StoredValue>(value));
        if (!truncate)
            segment[segment.Length - WalBlockHeader.TrailerSize - 1] ^= 1;

        var length = truncate ? segment.Length - 1 : segment.Length;
        await File.WriteAllBytesAsync(JournalPaths.BuildSegmentPath(Dir, 1), segment.AsMemory(0, length), token);
        using (var merge = new SnapshotMerge(Dir, token))
        {
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(merge, static m => m.Build(1, null, 1, 1, null));
            _ = await Assert.That(merge.PeakBatchBytes).IsGreaterThan(Convert.ToInt64(PreparedWalBlock.MaxGroupBytes));
        }

        _ = await Assert.That(Directory.GetFiles(Dir, "snp-*")).IsEmpty();
    }

    /// <summary>A covered entry still needs checksum validation on replay, without another payload allocation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CoveredEntry(CancellationToken token)
    {
        var data = new byte[PreparedWalBlock.MaxGroupBytes + 1];
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(data));
        var segment = await EncodeAsync(CacheKey.Default("covered"), entry);
        var path = JournalPaths.BuildSegmentPath(Dir, 1);
        await File.WriteAllBytesAsync(path, segment, token);
        var state = new State { NextSequence = 2, LastSnapshot = new SnapshotRef { Index = 1, LastAppliedSequence = 1 } };
        var recovery = WalRecovery.Prepare(Dir, state, [], token);
        using var records = recovery.Replay(token).GetEnumerator();
        var before = GC.GetAllocatedBytesForCurrentThread();
        var found = records.MoveNext();
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        _ = await Assert.That(found).IsFalse();
        _ = await Assert.That(allocated).IsLessThan(data.Length);

        segment[segment.Length - WalBlockHeader.TrailerSize - 1] ^= 1;
        await File.WriteAllBytesAsync(path, segment, token);
        using var damaged = recovery.Replay(token).GetEnumerator();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(damaged, static reader => reader.MoveNext());
    }

    private static async Task<byte[]> EncodeAsync(CacheKey key, NodeCacheEntry<StoredValue> entry)
    {
        var record = new JournalRecord
        {
            Key = key,
            Operation = JournalOperationKind.Put,
            EvictedKey = "other",
            PutPayload = new JournalPutPayload(JournalEntryPayload.PrepareEncode(entry)),
        };
        var block = PreparedWalBlock.Prepare([record]);
        var segment = new byte[WalBlockHeader.Segment.Length + block.TotalLength];
        await using var file = new MemoryStream(segment);
        file.Write(WalBlockHeader.Segment);
        block.WriteTo(file, 1);
        return segment;
    }
}
