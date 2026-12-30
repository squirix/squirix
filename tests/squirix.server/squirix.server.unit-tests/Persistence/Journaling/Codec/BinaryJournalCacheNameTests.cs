using System;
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

/// <summary>Verifies that persisted journal mutations retain an explicit cache name.</summary>
[Immutable]
public sealed class BinaryJournalCacheNameTests
{
    /// <summary>Cache mutations without a name cannot be replayed.</summary>
    /// <param name="remove">Whether the journal frame encodes a removal.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DecodeRejectsEmptyCacheName(bool remove)
    {
        var record = new JournalRecord
        {
            Sequence = 1,
            UnixMs = 123,
            Operation = remove ? JournalOperationKind.Remove : JournalOperationKind.Put,
            Key = new CacheKey(string.Empty, "key"),
            PutEntryBytes = remove ? null : JournalEntryPayloadKit.EncodePut("value"),
        };
        var prepared = BinaryJournalCodec.PrepareEncode(record);
        var bytes = BufferKit.ToOwnedBytes(prepared.BodyLength, (record, prepared), static (ctx, body) => _ = BinaryJournalCodec.Encode(ctx.record, body, in ctx.prepared));

        var ex = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static value => _ = BinaryJournalCodec.DecodeBlockRecord(value, 0, value.Length, 1));
        _ = await Assert.That(ex.Message).Contains("cache name", StringComparison.Ordinal);
    }
}
