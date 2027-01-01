using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Text.Unicode;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Replication;

/// <summary>The sparse map from snapshot outcome ordinals to the keys those outcomes follow.</summary>
internal static class GroupSnapshotRoutingKeys
{
    private const int EntryPrefixLength = 2 * sizeof(int);

    internal static long Charge(int keyLength) => keyLength == 0 ? 0L : EntryPrefixLength + long.CreateChecked(keyLength);

    internal static long Measure(IReadOnlyList<GroupIdempotencyRecord> outcomes)
    {
        var length = 0L;
        for (var i = 0; i < outcomes.Count; i++)
            length += Charge(outcomes[i].RoutingKey.Length);

        return length == 0 ? 0L : length + sizeof(int);
    }

    internal static bool TryRead(ReadOnlySpan<byte> buffer, ref int offset, int outcomeCount, List<GroupIdempotencyRecord>? outcomes, bool allowEmpty = false)
    {
        if (buffer.Length - offset < sizeof(int))
            return false;

        var count = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
        offset += sizeof(int);
        if (count < 0 || (!allowEmpty && count == 0) || count > outcomeCount)
            return false;

        var previous = -1;
        for (var i = 0; i < count; i++)
        {
            if (!TryReadKey(buffer, ref offset, outcomeCount, previous, out var ordinal, out var key))
                return false;

            outcomes?[ordinal] = outcomes[ordinal] with { RoutingKey = BufferEx.CopyToOwned(key) };

            previous = ordinal;
        }

        return true;
    }

    internal static void Write(Span<byte> buffer, ref int offset, IReadOnlyList<GroupIdempotencyRecord> outcomes)
    {
        var countOffset = offset;
        offset += sizeof(int);
        var count = 0;
        for (var ordinal = 0; ordinal < outcomes.Count; ordinal++)
        {
            var key = outcomes[ordinal].RoutingKey;
            if (key.IsEmpty)
                continue;

            BinaryPrimitives.WriteInt32LittleEndian(buffer[offset..], ordinal);
            BinaryPrimitives.WriteInt32LittleEndian(buffer[(offset + sizeof(int))..], key.Length);
            offset += EntryPrefixLength;
            key.Span.CopyTo(buffer[offset..]);
            offset += key.Length;
            count++;
        }

        BinaryPrimitives.WriteInt32LittleEndian(buffer[countOffset..], count);
    }

    private static bool TryReadKey(ReadOnlySpan<byte> buffer, scoped ref int offset, int count, int previous, out int ordinal, out ReadOnlySpan<byte> key)
    {
        ordinal = -1;
        key = default;
        if (buffer.Length - offset < EntryPrefixLength)
            return false;

        ordinal = BinaryPrimitives.ReadInt32LittleEndian(buffer[offset..]);
        var length = BinaryPrimitives.ReadInt32LittleEndian(buffer[(offset + sizeof(int))..]);
        offset += EntryPrefixLength;
        if (ordinal <= previous || ordinal >= count || length <= 0 || length > buffer.Length - offset)
            return false;

        key = buffer.Slice(offset, length);
        offset += length;
        return Utf8.IsValid(key);
    }
}
