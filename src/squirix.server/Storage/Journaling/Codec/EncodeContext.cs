using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Text;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Storage.Journaling.Codec;

/// <summary>The UTF-8 lengths of one journal record, measured once and reused by the encoder.</summary>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct EncodeContext
{
    private const int FieldLengthPrefixSize = sizeof(ushort);

    private EncodeContext(int keyNamespaceLength, int keyLength, int payloadUtf8Length, int evictedKeyLength)
    {
        KeyNamespaceLength = keyNamespaceLength;
        KeyLength = keyLength;
        PayloadUtf8Length = payloadUtf8Length;
        EvictedKeyLength = evictedKeyLength;
    }

    internal int BodyLength => BinaryJournalCodec.FixedPrefixSize + KeyNamespaceLength + KeyLength + PayloadUtf8Length;

    internal int EvictedKeyLength { get; }

    internal int KeyLength { get; }

    internal int KeyNamespaceLength { get; }

    internal int PayloadUtf8Length { get; }

    internal static EncodeContext From(JournalRecord record)
    {
        var namespaceLength = Encoding.UTF8.GetByteCount(record.Key.Namespace);
        var keyLength = Encoding.UTF8.GetByteCount(record.Key.Key);
        return record.Operation switch
        {
            JournalOperationKind.Put => ForMutation(record, namespaceLength, keyLength, record.PutPayload.Length),
            JournalOperationKind.Remove => ForMutation(record, namespaceLength, keyLength, 0),
            JournalOperationKind.AwaitDurabilityCommit or JournalOperationKind.WaitForStartup or JournalOperationKind.SnapshotCut =>
                throw new NotSupportedException("The length of the journal operation cannot be determined."),
            _ => throw new NotSupportedException("The length of the journal operation cannot be determined."),
        };
    }

    private static EncodeContext ForMutation(JournalRecord record, int namespaceLength, int keyLength, int entryLength)
    {
        var evictedKeyLength = 0;
        if (record.EvictedKey is { } evictedKey)
        {
            evictedKeyLength = Encoding.UTF8.GetByteCount(evictedKey);
            if (evictedKeyLength > ushort.MaxValue)
                throw new InvalidDataException("Journal eviction key exceeds maximum encoded length.");

            entryLength = checked(entryLength + FieldLengthPrefixSize + evictedKeyLength);
        }

        return new EncodeContext(namespaceLength, keyLength, entryLength, evictedKeyLength);
    }
}
