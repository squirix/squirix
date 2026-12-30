using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Round-trip tests for <see cref="BinaryJournalCodec" /> encode paths.</summary>
[Immutable]
public sealed class BinaryJournalCodecRoundTripTests
{
    private static readonly byte[] TruncatedFrameBody = [0x01, 0x02, 0x03, 0x04];

    /// <summary>A frame without a write time (zero) still decodes; recovery reads it as the server clock.</summary>
    [Test]
    public async Task DecodeKeepsUnknownTimestamp()
    {
        var bodyBytes = EncodeWithTimestamp(0);
        var decoded = BinaryJournalCodec.DecodeBlockRecord(bodyBytes, 0, bodyBytes.Length, 1);
        _ = await Assert.That(decoded.UnixMs).IsEqualTo(0);
    }

    /// <summary>Decode rejects a frame time no DateTimeOffset holds, which recovery and compaction would otherwise fail to convert.</summary>
    [Test]
    public async Task DecodeRejectsTimestampOutOfRange()
    {
        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(EncodeWithTimestamp(long.MaxValue), static value => _ = BinaryJournalCodec.DecodeBlockRecord(value, 0, value.Length, 1));
        _ = await Assert.That(ex.Message).Contains("timestamp", StringComparison.Ordinal);
    }

    /// <summary>Decode rejects truncated frame bodies.</summary>
    [Test]
    public async Task DecodeRejectsTruncatedFrameBody()
    {
        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(TruncatedFrameBody, static value => _ = BinaryJournalCodec.DecodeBlockRecord(value, 0, value.Length, 1));
        _ = await Assert.That(ex.Message).Contains("truncated", StringComparison.Ordinal);
    }

    /// <summary>Decode rejects a namespace length that runs past the frame body rather than letting the key slice throw.</summary>
    [Test]
    public async Task DecodeRejectsTruncatedKey()
    {
        var record = CreateRecord(JournalOperationKind.Remove);
        var prepared = BinaryJournalCodec.PrepareEncode(record);
        var bodyBytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));

        // The u16 namespace length follows the two length words, the i64 write time and the opcode byte.
        BinaryPrimitives.WriteUInt16LittleEndian(bodyBytes.AsSpan(17), ushort.MaxValue);
        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(bodyBytes, static value => _ = BinaryJournalCodec.DecodeBlockRecord(value, 0, value.Length, 1));
        _ = await Assert.That(ex.Message).Contains("truncated", StringComparison.Ordinal);
    }

    /// <summary>Decode rejects a truncated put payload or eviction key.</summary>
    /// <param name="eviction">Whether to damage the eviction field instead of the frame payload length.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DecodeRejectsTruncatedPutPayload(bool eviction)
    {
        var record = eviction ? CreateGuardRecord(7) : CreateRecord(JournalOperationKind.Put);
        var prepared = BinaryJournalCodec.PrepareEncode(record);
        var bodyBytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));
        if (eviction)
        {
            var offset = BinaryJournalCodec.FixedPrefixSize + prepared.KeyNamespaceLength + prepared.KeyLength;
            BinaryPrimitives.WriteUInt16LittleEndian(bodyBytes.AsSpan(offset), ushort.MaxValue);
        }
        else
        {
            BinaryPrimitives.WriteInt32LittleEndian(bodyBytes.AsSpan(21), bodyBytes.Length);
        }

        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(bodyBytes, static value => _ = BinaryJournalCodec.DecodeBlockRecord(value, 0, value.Length, 1));
        _ = await Assert.That(ex.Message).Contains(eviction ? "eviction key is truncated" : "truncated", StringComparison.Ordinal);
    }

    /// <summary>Decode rejects unknown opcodes.</summary>
    [Test]
    public async Task DecodeRejectsUnknownOpcode()
    {
        var record = CreateRecord(JournalOperationKind.Remove);
        var prepared = BinaryJournalCodec.PrepareEncode(record);
        var bodyBytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));
        bodyBytes[16] = 0xFF;
        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(bodyBytes, static value => _ = BinaryJournalCodec.DecodeBlockRecord(value, 0, value.Length, 1));
        _ = await Assert.That(ex.Message).Contains("Unknown journal opcode", StringComparison.Ordinal);
    }

    /// <summary>Encoded records match the WAL v7 layout and decode back, including non-ASCII text.</summary>
    /// <param name="caseIndex">The index of the record in the guard set.</param>
    /// <param name="expectedHex">The expected frame body bytes as hexadecimal.</param>
    /// <returns>A task that completes when the assertions finish.</returns>
    [Test]
    [Arguments(0, "23000000DCFFFFFF7B00000000000000010200050003000000C3A96BF09F9880010203")]
    [Arguments(3, "20000000DFFFFFFF7B00000000000000020200050000000000C3A96BF09F9880")]
    [Arguments(7, "29000000D6FFFFFF7B00000000000000070200050009000000C3A96BF09F98800400762DC3A9010203")]
    public async Task EncodeKeepsFrameBytes(int caseIndex, string expectedHex)
    {
        var record = CreateGuardRecord(caseIndex);
        var prepared = BinaryJournalCodec.PrepareEncode(record);
        var bodyBytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));
        _ = await Assert.That(Convert.ToHexString(bodyBytes)).IsEqualTo(expectedHex);

        _ = await Assert.That(BinaryPrimitives.ReadInt32LittleEndian(bodyBytes)).IsEqualTo(bodyBytes.Length);
        _ = await Assert.That(BinaryPrimitives.ReadInt32LittleEndian(bodyBytes.AsSpan(4))).IsEqualTo(~bodyBytes.Length);
        var decoded = BinaryJournalCodec.DecodeBlockRecord(bodyBytes, 0, bodyBytes.Length, 999);
        _ = await Assert.That(decoded.Sequence).IsEqualTo(999UL);
        _ = await Assert.That(decoded.Operation).IsEqualTo(record.Operation);
        _ = await Assert.That(decoded.EvictedKey).IsEqualTo(record.EvictedKey);
        _ = await Assert.That(decoded.Key).IsEqualTo(record.Key);
        _ = await Assert.That(decoded.PutEntryBytes.Span.SequenceEqual(record.PutEntryBytes.Span)).IsTrue();
    }

    /// <summary>Internal-only journal operations must not be prepared for on-disk encoding.</summary>
    [Test]
    public async Task PrepareEncodeRejectsInternalOnlyOps()
    {
        var record = new JournalRecord
        {
            Sequence = 1,
            UnixMs = 1,
            Operation = JournalOperationKind.AwaitDurabilityCommit,
            Key = CacheKey.Default("k"),
        };

        var ex = NodeExceptionAssert.For<NotSupportedException>().Throws(record, static value => BinaryJournalCodec.PrepareEncode(value));
        _ = await Assert.That(ex.Message).Contains("cannot be determined", StringComparison.Ordinal);
    }

    /// <summary>Put journal records round-trip through PrepareEncode, Encode, and Decode.</summary>
    [Test]
    public Task PrepareEncodeRoundTripsPut() => PrepareEncodeRoundTripsDecodeCoreAsync(JournalOperationKind.Put);

    /// <summary>Remove journal records round-trip through PrepareEncode, Encode, and Decode.</summary>
    [Test]
    public Task PrepareEncodeRoundTripsRemove() => PrepareEncodeRoundTripsDecodeCoreAsync(JournalOperationKind.Remove);

    private static JournalRecord CreateGuardRecord(int caseIndex)
    {
        var key = new CacheKey("é", "k😀");
        byte[] entry = [1, 2, 3];
        return caseIndex switch
        {
            0 => new JournalRecord { Sequence = 7, UnixMs = 123, Operation = JournalOperationKind.Put, Key = key, PutEntryBytes = entry },
            3 => new JournalRecord { Sequence = 7, UnixMs = 123, Operation = JournalOperationKind.Remove, Key = key },
            7 => new JournalRecord { Sequence = 7, UnixMs = 123, Operation = JournalOperationKind.Put, Key = key, PutEntryBytes = entry, EvictedKey = "v-é" },
            _ => throw new ArgumentOutOfRangeException(nameof(caseIndex), caseIndex, "Unknown guard case."),
        };
    }

    private static JournalRecord CreateRecord(JournalOperationKind operation)
    {
        var key = new CacheKey("ns", "codec-key");
        return operation switch
        {
            JournalOperationKind.Put => new JournalRecord
            {
                Sequence = 1,
                UnixMs = 123,
                Operation = JournalOperationKind.Put,
                Key = key,
                PutEntryBytes = JournalEntryPayloadKit.EncodePut("value"),
            },
            JournalOperationKind.Remove => new JournalRecord
            {
                Sequence = 2,
                UnixMs = 123,
                Operation = JournalOperationKind.Remove,
                Key = key,
            },
            JournalOperationKind.AwaitDurabilityCommit or JournalOperationKind.WaitForStartup or JournalOperationKind.SnapshotCut =>
                throw new ArgumentOutOfRangeException(nameof(operation), operation, "Unsupported encodable operation."),
            _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, "Unsupported encodable operation."),
        };
    }

    /// <summary>Encodes a valid put frame, then overwrites its write time with <paramref name="unixMs" />.</summary>
    /// <param name="unixMs">The write time to stamp into the encoded frame body.</param>
    /// <returns>The frame body bytes carrying the stamped write time.</returns>
    private static byte[] EncodeWithTimestamp(long unixMs)
    {
        var record = CreateRecord(JournalOperationKind.Put);
        var prepared = BinaryJournalCodec.PrepareEncode(record);
        var bodyBytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));

        // The write time follows the u64 sequence that opens the frame body.
        BinaryPrimitives.WriteInt64LittleEndian(bodyBytes.AsSpan(sizeof(ulong)), unixMs);
        return bodyBytes;
    }

    private static async Task PrepareEncodeRoundTripsDecodeCoreAsync(JournalOperationKind operation)
    {
        var record = CreateRecord(operation);
        var prepared = BinaryJournalCodec.PrepareEncode(record);

        // Golden frame-body lengths from the documented wire layout
        // (FixedPrefixSize 25 + UTF-8 key bytes + operation payload), not recomputed
        // through EncodeContext.From: comparing the helper with itself could never fail.
        var expectedBodyLength = operation switch
        {
            // 25 prefix + 11 key ("ns" + "codec-key") + 22 payload:
            // flags (2) + version (8) + empty tags (2) + string "value" (1 + 4 + 5).
            JournalOperationKind.Put => 58,
            JournalOperationKind.Remove => 36,
            JournalOperationKind.AwaitDurabilityCommit or JournalOperationKind.WaitForStartup or JournalOperationKind.SnapshotCut =>
                throw new ArgumentOutOfRangeException(nameof(operation), operation, "No golden body length for internal-only operation."),
            _ => throw new ArgumentOutOfRangeException(nameof(operation), operation, "No golden body length for operation."),
        };
        _ = await Assert.That(prepared.BodyLength).IsEqualTo(expectedBodyLength);

        var bodyBytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));

        var decoded = BinaryJournalCodec.DecodeBlockRecord(bodyBytes, 0, bodyBytes.Length, 1);
        _ = await Assert.That(decoded.Operation).IsEqualTo(operation);
        _ = await Assert.That(decoded.Key.Namespace).IsEqualTo(record.Key.Namespace);
        _ = await Assert.That(decoded.Key.Key).IsEqualTo(record.Key.Key);

        if (operation is JournalOperationKind.Put)
            _ = await Assert.That(decoded.PutEntryBytes.Length).IsEqualTo(record.PutEntryBytes.Length);
    }
}
