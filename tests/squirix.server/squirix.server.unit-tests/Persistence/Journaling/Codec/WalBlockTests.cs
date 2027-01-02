using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Codecs;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Independent byte vectors and offline WAL recovery boundaries.</summary>
[Immutable]
public sealed class WalBlockTests
{
    private const string Golden = "534A524E0753424C4B0100000000000000010000001B000000B2898BE8FABDFA211B000000E4FFFFFF00000000000000000201000100000000006E6B444F4E45FABDFA21";

    /// <summary>Every single-bit error fails before the callback, even on an active segment.</summary>
    [Test]
    public void AllBitFlipsFail()
    {
        var bytes = Convert.FromHexString(Golden);
        for (var i = 0; i < bytes.Length; i++)
            for (var bit = 0; bit < 8; bit++)
            {
                bytes[i] ^= Convert.ToByte(1 << bit);
                Reject(bytes);
                bytes[i] ^= Convert.ToByte(1 << bit);
            }
    }

    /// <summary>All operation variants keep their metadata and block-relative offsets.</summary>
    [Test]
    public async Task AllOpcodesRoundTrip()
    {
        var first = new ReplicaEntryOrigin(new Guid(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), 17);
        var second = new ReplicaEntryOrigin(new Guid(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), 28);
        var original = new NodeCacheEntry<string>("value", 4, DateTime.UnixEpoch.AddTicks(123456789)).WithReplicaOrigin(in first);
        var moved = original.MoveToReplica(in second);
        var encoded = new byte[CacheEntryCodec.ComputeEncodedLength(moved)];
        CacheEntryCodec.Write(moved, encoded);
        JournalRecord[] source =
        [
            Put(encoded),
            Remove(),
            Put(encoded),
        ];
        source[2].EvictedKey = "victim";

        await using var stream = Segment();
        PreparedWalBlock.Prepare(source).WriteTo(stream, 31);
        var groups = new List<JournalRecord[]>();
        var (next, _, _) = WalBlockScanner.Scan(stream, 31, false, groups.Add);
        _ = await Assert.That(next).IsEqualTo(34UL);
        _ = await Assert.That(groups.Count).IsEqualTo(1);
        var records = groups[0];
        _ = await Assert.That(records.Length).IsEqualTo(3);
        for (var i = 0; i < source.Length; i++)
        {
            var actual = records[i];
            var expected = source[i];
            _ = await Assert.That(actual.Sequence).IsEqualTo(31UL + Convert.ToUInt64(i));
            _ = await Assert.That(actual.Operation).IsEqualTo(expected.Operation);
            _ = await Assert.That(actual.Key).IsEqualTo(expected.Key);
            _ = await Assert.That(actual.UnixMs).IsEqualTo(expected.UnixMs);
            _ = await Assert.That(actual.EvictedKey).IsEqualTo(expected.EvictedKey);
            _ = await Assert.That(actual.PutEntryBytes.Span.SequenceEqual(expected.PutEntryBytes.Span)).IsTrue();
        }
    }

    /// <summary>Reject impossible fields even with valid checksums and a complete trailer.</summary>
    [Test]
    public void BoundsAndContinuity()
    {
        foreach (var (offset, value) in new[] { (9, 2), (17, 0), (17, 4097), (21, -1), (21, 24), (21, int.MaxValue), (33, 26), (37, 0), (54, 2) })
        {
            var bytes = Convert.FromHexString(Golden);
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(offset), value);
            Reseal(bytes);
            Reject(bytes);
        }

        using var stream = Segment();
        var pair = PreparedWalBlock.Prepare([Remove(), Remove()]);
        pair.WriteTo(stream, 1);
        var group = stream.ToArray();
        group[17] = 1;
        Reseal(group);
        Reject(group);
        group[17] = 2;
        group[33 + 27 + 16] = 255;
        Reseal(group);
        Reject(group);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(pair, static block => block.WriteTo(Stream.Null, ulong.MaxValue - 1));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(pair, static block => block.WriteTo(Stream.Null, 0));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(new JournalRecord[4097], static records => PreparedWalBlock.Prepare(records));
    }

    /// <summary>An incomplete trailer cannot hide a bad payload or contradictory prefix.</summary>
    [Test]
    public void DamagedTail()
    {
        foreach (var (cut, damaged) in new[] { (3, 1), (8, 6), (12, 9), (32, 30), (60, 59), (66, 65) })
        {
            var bytes = Convert.FromHexString(Golden)[..cut];
            bytes[damaged] ^= 1;
            Reject(bytes);
        }
    }

    /// <summary>Only exact segment and group boundaries are clean ends.</summary>
    [Test]
    public async Task EveryTruncation()
    {
        await using var stream = Segment();
        PreparedWalBlock.Prepare([Remove()]).WriteTo(stream, 1);
        var boundary = stream.Length;
        PreparedWalBlock.Prepare([Remove(), Remove()]).WriteTo(stream, 2);
        var bytes = stream.ToArray();
        for (var cut = 0; cut <= bytes.Length; cut++)
        {
            await using var input = new MemoryStream(bytes, 0, cut, false);
            var groups = new List<JournalRecord[]>();
            var result = WalBlockScanner.Scan(input, 1, true, groups.Add);
            var valid = cut >= 5 ? 5L : 0L;
            var count = 0;
            var next = 1UL;
            if (cut >= boundary)
                (valid, count, next) = (boundary, 1, 2UL);
            if (cut == bytes.Length)
                (valid, count, next) = (bytes.Length, 2, 4UL);

            var clean = cut == valid && cut != 0;
            _ = await Assert.That(groups.Count).IsEqualTo(count);
            _ = await Assert.That(result).IsEqualTo((next, valid, !clean));
            if (clean)
                _ = await Assert.That(WalBlockScanner.Scan(input, 1, false, static _ => { })).IsEqualTo(result);
            else
                _ = NodeExceptionAssert.For<InvalidDataException>().Throws(input, static file => WalBlockScanner.Scan(file, 1, false, static _ => { }));
        }
    }

    /// <summary>Writer-assigned ordering leaves prepared bytes and the input record alone.</summary>
    [Test]
    public async Task GoldenRemove()
    {
        await using var stream = Segment();
        var record = Remove();
        record.Sequence = 98;
        var block = PreparedWalBlock.Prepare([record]);
        block.WriteTo(stream, 1);
        var bytes = stream.ToArray();
        _ = await Assert.That(Convert.ToHexString(bytes)).IsEqualTo(Golden);
        _ = await Assert.That(record.Sequence).IsEqualTo(98UL);
        _ = await Assert.That(block.RequiresRoll(5, bytes.Length)).IsFalse();
        _ = await Assert.That(block.RequiresRoll(6, bytes.Length)).IsTrue();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(block, static value => value.RequiresRoll(5, value.TotalLength + 4));
        await using var other = Segment();
        block.WriteTo(other, 2);
        _ = await Assert.That(other.ToArray().AsSpan(33, 27).SequenceEqual(bytes.AsSpan(33, 27))).IsTrue();
    }

    /// <summary>A large segmented value fits one dedicated block but cannot be grouped.</summary>
    [Test]
    public async Task LargeTail()
    {
        var data = new byte[PreparedWalBlock.MaxGroupBytes + 1];
        data[^1] = 42;
        var value = StoredValue.FromBinary(data);
        var entry = new NodeCacheEntry<StoredValue>(value, 1);
        var prepared = PreparedJournalEntryBase.From(entry);
        var record = new JournalRecord { Operation = JournalOperationKind.Put, Key = CacheKey.Default("large"), PutPayload = new JournalPutPayload(prepared) };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(record, static item => PreparedWalBlock.Prepare([item, Remove()]));
        await using var stream = Segment();
        PreparedWalBlock.Prepare([record]).WriteTo(stream, 1);
        var groups = new List<JournalRecord[]>();
        _ = WalBlockScanner.Scan(stream, 1, false, groups.Add);
        _ = await Assert.That(groups[0][0].PutEntryBytes.Span.EndsWith(data)).IsTrue();
    }

    /// <summary>Validation bounds memory and checks the final payload byte, maximum key lengths and trailer.</summary>
    [Test]
    public async Task ValidateLargeBlock()
    {
        var key = new string('k', ushort.MaxValue);
        var record = Put(new byte[PreparedWalBlock.MaxGroupBytes]);
        record.Key = new CacheKey(key, key);
        record.EvictedKey = key;
        var block = PreparedWalBlock.Prepare([record]);
        var bytes = new byte[WalBlockHeader.Segment.Length + block.TotalLength];
        await using var stream = new MemoryStream(bytes);
        stream.Write(WalBlockHeader.Segment);
        block.WriteTo(stream, 1);
        var ranges = new List<(ulong First, ulong Last)>();
        var before = GC.GetAllocatedBytesForCurrentThread();
        using var input = new WalInput(stream);
        var result = WalBlockScanner.Validate(input, 1, true, (first, last) => ranges.Add((first, last)), false);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        _ = await Assert.That(allocated).IsLessThan(long.CreateChecked(PreparedWalBlock.MaxGroupBytes));
        _ = await Assert.That(result).IsEqualTo((2UL, stream.Length, false));
        _ = await Assert.That(ranges.Count).IsEqualTo(1);
        _ = await Assert.That(ranges[0]).IsEqualTo((1UL, 1UL));

        stream.SetLength(bytes.Length - 1);
        using var torn = new WalInput(stream);
        var partial = WalBlockScanner.Validate(torn, 1, true, (first, last) => ranges.Add((first, last)), false);
        _ = await Assert.That(partial).IsEqualTo((1UL, long.CreateChecked(WalBlockHeader.Segment.Length), true));
        _ = await Assert.That(ranges.Count).IsEqualTo(1);

        bytes[^(WalBlockHeader.TrailerSize + 1)] ^= 1;
        RejectLarge(bytes);
        bytes[^(WalBlockHeader.TrailerSize + 1)] ^= 1;
        bytes[WalBlockHeader.Segment.Length + WalBlockHeader.Size + BinaryJournalCodec.MaxRecordPrefixSize - 1] = byte.MaxValue;
        Reseal(bytes);
        RejectLarge(bytes);
    }

    /// <summary>Reopening a segment never rewrites or repairs incompatible data.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task Restart(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("wal-restart");
        var path = Path.Join(dir, "segment");
        var bytes = Convert.FromHexString(Golden);
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);
        for (var i = 0; i < 2; i++)
        {
            await using var input = File.OpenRead(path);
            var groups = new List<JournalRecord[]>();
            var (next, _, _) = WalBlockScanner.Scan(input, 1, true, groups.Add);
            _ = await Assert.That(next).IsEqualTo(2UL);
            _ = await Assert.That(groups[0][0].Key).IsEqualTo(new CacheKey("n", "k"));
        }

        _ = await Assert.That((await File.ReadAllBytesAsync(path, cancellationToken)).AsSpan().SequenceEqual(bytes)).IsTrue();
        bytes[4] = 6;
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);
        await using var old = File.OpenRead(path);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(old, static file => WalBlockScanner.Scan(file, 1, true, Unexpected));
        _ = await Assert.That((await File.ReadAllBytesAsync(path, cancellationToken)).AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    private static JournalRecord Put(byte[] bytes) => new()
    {
        Key = new CacheKey("n", "key"),
        UnixMs = 1234,
        Operation = JournalOperationKind.Put,
        PutEntryBytes = bytes,
    };

    private static void Reject(byte[] bytes)
    {
        using var input = new MemoryStream(bytes, false);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(input, static file => WalBlockScanner.Scan(file, 1, true, Unexpected));
    }

    private static void RejectLarge(byte[] bytes)
    {
        using var stream = new MemoryStream(bytes, false);
        using var input = new WalInput(stream);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(input, static file =>
            WalBlockScanner.Validate(file, 1, true, static (_, _) => throw new InvalidOperationException("Accepted a corrupt record."), false));
    }

    private static JournalRecord Remove() => new() { Key = new CacheKey("n", "k"), Operation = JournalOperationKind.Remove };

    private static void Reseal(byte[] bytes)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(25), Crc32C.Compute(bytes.AsSpan(33, bytes.Length - 41)));
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(29), Crc32C.Compute(bytes.AsSpan(5, 24)));
        bytes.AsSpan(29, 4).CopyTo(bytes.AsSpan(bytes.Length - 4));
    }

    private static MemoryStream Segment()
    {
        var stream = new MemoryStream();
        stream.Write(WalBlockHeader.Segment);
        return stream;
    }

    private static void Unexpected(JournalRecord[] records) => throw new InvalidOperationException("Exposed an invalid group.");
}
