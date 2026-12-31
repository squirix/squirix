using System;
using System.Buffers.Binary;
using System.IO;
using System.Text;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

/// <summary>Sorted snapshot body. A key without an entry is a scratch-only tombstone.</summary>
internal sealed class SnapshotRow
{
    private readonly int _keyLength;

    internal SnapshotRow(byte[] body)
    {
        Body = body;
        var first = FieldLength(body);
        _keyLength = first + FieldLength(body.AsSpan(first));
        Number = int.CreateChecked(Crc32C.Compute(body.AsSpan(0, _keyLength)) % SnapshotGeneration.Width);
    }

    internal byte[] Body { get; }

    internal bool Deleted => Body.Length == _keyLength;

    internal int Number { get; }

    internal static SnapshotRow Create(CacheKey key, ReadOnlySpan<byte> payload)
    {
        var length = checked(4 + Encoding.UTF8.GetByteCount(key.Namespace) + Encoding.UTF8.GetByteCount(key.Key) + payload.Length);
        if (length > SnapshotCodec.MaxRecordBodyLength)
            throw new InvalidDataException("Snapshot entry exceeds the record limit.");

        var body = GC.AllocateUninitializedArray<byte>(length);
        var offset = SnapshotCodec.WriteUtf8Prefixed(key.Namespace, body);
        offset += SnapshotCodec.WriteUtf8Prefixed(key.Key, body.AsSpan(offset));
        payload.CopyTo(body.AsSpan(offset));
        return new SnapshotRow(body);
    }

    internal int CompareTo(SnapshotRow? other)
    {
        if (other == null)
            return 1;

        var order = Number.CompareTo(other.Number);
        return order != 0 ? order : Body.AsSpan(0, _keyLength).SequenceCompareTo(other.Body.AsSpan(0, other._keyLength));
    }

    internal long Expiry()
    {
        var payload = Body.AsSpan(_keyLength);
        var invalid = !JournalEntryPayload.TryDecode<StoredValue>(payload, out var entry, out var consumed) ||
            entry == null || entry.Expiration != null || consumed != payload.Length;
        return invalid
            ? throw new InvalidDataException("Invalid incremental snapshot entry.")
            : entry!.ExpiresUtc?.Ticks ?? long.MaxValue;
    }

    private static int FieldLength(ReadOnlySpan<byte> source)
    {
        return source.Length < 2 || BinaryPrimitives.ReadUInt16LittleEndian(source) > source.Length - 2
            ? throw new InvalidDataException("Invalid partition key length.")
            : 2 + BinaryPrimitives.ReadUInt16LittleEndian(source);
    }
}
