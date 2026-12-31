using System;
using System.Buffers.Binary;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.TestKit;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>WAL record boundaries apply even when the backing block contains more records.</summary>
[Immutable]
public sealed class WalRecordBoundaryTests
{
    /// <summary>Rejects invalid keys, a remove with data and a put extending into the next record.</summary>
    /// <param name="field">Offset of the field to corrupt.</param>
    [Test]
    [Arguments(16)]
    [Arguments(21)]
    [Arguments(25)]
    [Arguments(26)]
    [Arguments(29)]
    public void RejectsInvalidRecord(int field)
    {
        var record = new JournalRecord
        {
            Key = new CacheKey("n", "k"),
            Operation = JournalOperationKind.Put,
            EvictedKey = "v",
            PutEntryBytes = new byte[] { 1, 2, 3 },
        };
        var context = BinaryJournalCodec.PrepareEncode(record);
        var buffer = new byte[context.BodyLength + 16];
        var length = BinaryJournalCodec.Encode(record, buffer, in context);
        if (field == 21)
            BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(field), context.PayloadUtf8Length + 1);
        else
            buffer[field] = field == 16 ? Convert.ToByte(2) : byte.MaxValue;

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (buffer, length),
            static state => _ = BinaryJournalCodec.DecodeBlockRecord(state.buffer, 0, state.length, 1));
    }
}
