using System;
using System.Buffers.Binary;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.TestKit;
using Squirix.Server.Utils;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Verifies direct journal writes against pre-encoded entries.</summary>
[Immutable]
public sealed class JournalDirectWriteTests
{
    /// <summary>Direct encoding preserves the exact frame body, including the optional eviction key.</summary>
    /// <param name="evict">Whether the put includes an eviction key.</param>
    /// <param name="size">The binary value length.</param>
    [Test]
    [Arguments(false, 0)]
    [Arguments(false, 1)]
    [Arguments(false, 255)]
    [Arguments(true, 65_536)]
    [Arguments(true, 262_145)]
    public async Task PreparedPutMatchesEncodedFrame(bool evict, int size)
    {
        var bytes = new byte[size];
        Array.Fill<byte>(bytes, 0xAF);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(bytes), 7, DateTime.UnixEpoch);
        var record = CreatePut(evict);
        var expected = JournalEntryPayloadKit.Encode(entry);
        record.PutPayload = expected;
        var reference = EncodeBody(record);

        foreach (var hint in new[] { 1, expected.Length, expected.Length + 1 })
        {
            record.PutPayload = new JournalPutPayload(JournalEntryPayload.PrepareEncode(entry, hint));
            var body = EncodeBody(record);
            _ = await Assert.That(body.AsSpan().SequenceEqual(reference)).IsTrue();
            var decoded = BinaryJournalCodec.DecodeBlockRecord(body, 0, body.Length, 1);
            _ = await Assert.That(decoded.PutEntryBytes.Span.SequenceEqual(expected)).IsTrue();
        }
    }

    /// <summary>Preparing a stored binary value and writing its frame must not allocate another value-sized array.</summary>
    [Test]
    public async Task PreparedPutWritesIntoFinalBuffer()
    {
        const int size = 1024 * 1024;
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(new byte[size]));
        var record = CreatePut(true);
        var destination = new byte[size * 2];
        var before = GC.GetAllocatedBytesForCurrentThread();
        record.PutPayload = new JournalPutPayload(JournalEntryPayload.PrepareEncode(entry));
        var context = BinaryJournalCodec.PrepareEncode(record);
        var written = BinaryJournalCodec.Encode(record, destination.AsSpan(0, context.BodyLength), in context);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        _ = await Assert.That(written).IsEqualTo(context.BodyLength);
        _ = await Assert.That(allocated).IsLessThan(size);
        var decoded = BinaryJournalCodec.DecodeBlockRecord(destination, 0, written, 1);
        _ = await Assert.That(decoded.PutEntryBytes.Span.SequenceEqual(JournalEntryPayloadKit.Encode(entry))).IsTrue();
    }

    /// <summary>The segmented representation retains the original suffix and produces the same block as contiguous encoding.</summary>
    /// <param name="assembled">Whether to assemble the entry around a separately prepared value.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SegmentedPutMatchesContiguousFrame(bool assembled)
    {
        const int offset = 37;
        var bytes = new byte[(16 * 1024 * 1024) + offset + 1];
        bytes[offset] = 7;
        bytes[^1] = 42;
        var value = StoredValue.FromPayloadSuffix(StoredValueKind.Binary, bytes, offset);
        var entry = new NodeCacheEntry<StoredValue>(value, 7, DateTime.UnixEpoch);
        var record = CreatePut(true);
        using var prepared = PreparedJournalValue.FromStored(in value);
        record.PutPayload = new JournalPutPayload(assembled ? PreparedJournalEntryBase.WithValue(entry, prepared) : JournalEntryPayload.PrepareEncode(entry));
        var reference = EncodeBody(record);
        var before = GC.GetAllocatedBytesForCurrentThread();
        var item = PreparedWalBlock.Prepare([record], reference.Length, true);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        try
        {
            _ = await Assert.That(allocated).IsLessThan(bytes.Length);
            var expected = PreparedWalBlock.Prepare([record]);
            var actual = new byte[item.TotalLength];
            var contiguous = new byte[expected.TotalLength];
            item.CopyTo(actual, record.Sequence);
            expected.CopyTo(contiguous, record.Sequence);
            _ = await Assert.That(actual.AsSpan().SequenceEqual(contiguous)).IsTrue();
            _ = await Assert.That(actual.AsSpan(WalBlockHeader.Size, reference.Length).SequenceEqual(reference)).IsTrue();
            _ = await Assert.That(item.TotalLength).IsEqualTo(reference.Length + WalBlockHeader.Size + WalBlockHeader.TrailerSize);
            var checksum = BinaryPrimitives.ReadUInt32LittleEndian(actual.AsSpan(20));
            _ = await Assert.That(checksum).IsEqualTo(Crc32C.Compute(actual.AsSpan(WalBlockHeader.Size, reference.Length)));
            _ = await Assert.That(actual.AsSpan(WalBlockHeader.Size + reference.Length - bytes.Length + offset, bytes.Length - offset).SequenceEqual(bytes.AsSpan(offset))).IsTrue();
        }
        finally
        {
            item.Release();
        }
    }

    /// <summary>A short entry write cannot leave an uninitialized suffix for the checksum to cover.</summary>
    [Test]
    public void ShortWriteRejectsFrame()
    {
        var record = CreatePut(true);
        record.PutPayload = new JournalPutPayload(new ShortWriter());
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(record, static candidate => _ = EncodeBody(candidate));
    }

    private static JournalRecord CreatePut(bool evict) => new()
    {
        Key = new CacheKey("é", "k😀"),
        Sequence = 7,
        UnixMs = 123,
        Operation = JournalOperationKind.Put,
        EvictedKey = evict ? "v-é" : null,
    };

    private static byte[] EncodeBody(JournalRecord record)
    {
        var context = BinaryJournalCodec.PrepareEncode(record);
        var bytes = new byte[context.BodyLength];
        _ = BinaryJournalCodec.Encode(record, bytes, in context);
        return bytes;
    }

    [Immutable]
    private sealed class ShortWriter : IJournalEntryWriter
    {
        public int GetEncodedLength() => 2;

        public int WriteTo(Span<byte> destination)
        {
            destination[0] = 1;
            return 1;
        }
    }
}
