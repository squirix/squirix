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
    private readonly byte[]? _frame;
    private readonly int _keyLength;

    internal SnapshotRow(byte[] body)
        : this(body, null, body.Length)
    {
    }

    private SnapshotRow(byte[] head, byte[]? frame, int length)
    {
        Head = head;
        _frame = frame;
        Length = length;
        var first = FieldLength(head);
        _keyLength = first + FieldLength(head.AsSpan(first));
        Number = int.CreateChecked(Crc32C.Compute(head.AsSpan(0, _keyLength)) % SnapshotGeneration.Width);
    }

    internal byte[] Body => _frame == null ? Head : throw new InvalidOperationException("Expected a contiguous snapshot row.");

    internal bool Deleted => Length == _keyLength;

    internal byte[] Head { get; }

    internal int Length { get; }

    internal int Number { get; }

    internal ReadOnlySpan<byte> Tail => _frame == null ? default : _frame.AsSpan(_frame.Length - (Length - _keyLength));

    internal static SnapshotRow Create(CacheKey key, ReadOnlySpan<byte> payload, byte[]? ownedFrame = null)
    {
        var keyLength = checked(4 + Encoding.UTF8.GetByteCount(key.Namespace) + Encoding.UTF8.GetByteCount(key.Key));
        var length = checked(keyLength + payload.Length);
        if (length > SnapshotCodec.MaxRecordBodyLength)
            throw new InvalidDataException("Snapshot entry exceeds the record limit.");

        var split = ownedFrame != null && payload.Length <= ownedFrame.Length && payload == ownedFrame.AsSpan(ownedFrame.Length - payload.Length);
        var body = GC.AllocateUninitializedArray<byte>(split ? keyLength : length);
        var offset = SnapshotCodec.WriteUtf8Prefixed(key.Namespace, body);
        offset += SnapshotCodec.WriteUtf8Prefixed(key.Key, body.AsSpan(offset));
        if (split)
            return new SnapshotRow(body, ownedFrame, length);

        payload.CopyTo(body.AsSpan(offset));
        return new SnapshotRow(body);
    }

    internal int CompareTo(SnapshotRow? other)
    {
        if (other == null)
            return 1;

        var order = Number.CompareTo(other.Number);
        return order != 0 ? order : Head.AsSpan(0, _keyLength).SequenceCompareTo(other.Head.AsSpan(0, other._keyLength));
    }

    internal long Expiry()
    {
        var payload = _frame == null ? Head.AsSpan(_keyLength) : Tail;
        var invalid = !JournalEntryPayload.TryDecode<StoredValue>(payload, out var entry, out var consumed, _frame ?? Head) ||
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
