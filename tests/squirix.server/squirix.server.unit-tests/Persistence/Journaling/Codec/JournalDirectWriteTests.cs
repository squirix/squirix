using System;
using System.Buffers.Binary;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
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
    /// <summary>Direct encoding preserves the exact frame body, including optional operation and eviction fields.</summary>
    /// <param name="layout">The mutation metadata layout (operation ID, fingerprint and eviction).</param>
    /// <param name="size">The binary value length.</param>
    [Test]
    [Arguments(0, 0)]
    [Arguments(1, 1)]
    [Arguments(2, 255)]
    [Arguments(4, 65_536)]
    [Arguments(5, 262_145)]
    public async Task PreparedPutMatchesEncodedFrame(int layout, int size)
    {
        var bytes = new byte[size];
        Array.Fill<byte>(bytes, 0xAF);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(bytes), 7, DateTime.UnixEpoch);
        var record = CreatePut(layout);
        var expected = JournalEntryPayloadKit.Encode(entry);
        record.PutPayload = expected;
        var reference = EncodeBody(record);

        foreach (var hint in new[] { 1, expected.Length, expected.Length + 1 })
        {
            record.PutPayload = new JournalPutPayload(JournalEntryPayload.PrepareEncode(entry, hint));
            var body = EncodeBody(record);
            _ = await Assert.That(body.AsSpan().SequenceEqual(reference)).IsTrue();
            var decoded = BinaryJournalCodec.Decode(body, body.Length);
            _ = await Assert.That(decoded.PutEntryBytes.Span.SequenceEqual(expected)).IsTrue();
        }
    }

    /// <summary>Preparing a stored binary value and writing its frame must not allocate another value-sized array.</summary>
    [Test]
    public async Task PreparedPutWritesIntoFinalBuffer()
    {
        const int size = 1024 * 1024;
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromBinary(new byte[size]));
        var record = CreatePut(5);
        var destination = new byte[size * 2];
        var before = GC.GetAllocatedBytesForCurrentThread();
        record.PutPayload = new JournalPutPayload(JournalEntryPayload.PrepareEncode(entry));
        var context = BinaryJournalCodec.PrepareEncode(record);
        var written = BinaryJournalCodec.Encode(record, destination.AsSpan(0, context.BodyLength), in context);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        _ = await Assert.That(written).IsEqualTo(context.BodyLength);
        _ = await Assert.That(allocated).IsLessThan(size);
        var decoded = BinaryJournalCodec.Decode(destination, written);
        _ = await Assert.That(decoded.PutEntryBytes.Span.SequenceEqual(JournalEntryPayloadKit.Encode(entry))).IsTrue();
    }

    /// <summary>The segmented representation retains the original suffix and seals exactly the legacy body.</summary>
    /// <param name="assembled">Whether to assemble the entry around a separately prepared value.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SegmentedPutMatchesContiguousFrame(bool assembled)
    {
        const int offset = 37;
        var bytes = new byte[JournalWriteBatchBuffer.DefaultCapacityBytes + offset + 1];
        bytes[offset] = 7;
        bytes[^1] = 42;
        var value = StoredValue.FromPayloadSuffix(StoredValueKind.Binary, bytes, offset);
        var entry = new NodeCacheEntry<StoredValue>(value, 7, DateTime.UnixEpoch);
        var record = CreatePut(5);
        using var prepared = PreparedJournalValue.FromStored(in value);
        record.PutPayload = new JournalPutPayload(assembled ? PreparedJournalEntryBase.WithValue(entry, prepared) : JournalEntryPayload.PrepareEncode(entry));
        var reference = EncodeBody(record);
        var context = BinaryJournalCodec.PrepareEncode(record);
        var before = GC.GetAllocatedBytesForCurrentThread();
        var item = JournalAppendEncoder.EncodeAppend(record, in context, null);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        var frame = item.FrameBytes!;
        try
        {
            _ = await Assert.That(allocated).IsLessThan(bytes.Length);
            _ = await Assert.That(item.ValueTail.Equals(bytes.AsMemory(offset))).IsTrue();
            _ = await Assert.That(item.FrameLength).IsEqualTo(JournalFraming.FrameTotalLength(reference.Length));
            _ = await Assert.That(BinaryPrimitives.ReadInt32LittleEndian(frame)).IsEqualTo(reference.Length);
            var prefix = reference.Length - item.ValueTail.Length;
            _ = await Assert.That(frame.AsSpan(JournalFraming.FrameHeaderSize, prefix).SequenceEqual(reference.AsSpan(0, prefix))).IsTrue();
            _ = await Assert.That(item.ValueTail.Span.SequenceEqual(reference.AsSpan(prefix))).IsTrue();
            var crc = BinaryPrimitives.ReadUInt32LittleEndian(frame.AsSpan(JournalFraming.FrameHeaderSize + prefix));
            _ = await Assert.That(crc).IsEqualTo(Crc32C.Compute(reference));
        }
        finally
        {
            PayloadBuffer.Release(frame);
        }
    }

    /// <summary>A short entry write cannot leave an uninitialized suffix for the checksum to cover.</summary>
    [Test]
    public void ShortWriteRejectsFrame()
    {
        var record = CreatePut(5);
        record.PutPayload = new JournalPutPayload(new ShortWriter());
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(record, static candidate => _ = EncodeBody(candidate));
    }

    private static JournalRecord CreatePut(int layout) => new()
    {
        Key = new CacheKey("é", "k😀"),
        Sequence = 7,
        UnixMs = 123,
        Operation = JournalOperationKind.Put,
        MutationOperationId = layout is 1 or 2 or 5 ? "op-é" : null,
        MutationFingerprint = layout is 1 or 5 ? "fp-😀" : null,
        EvictedKey = layout is 4 or 5 ? "v-é" : null,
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
