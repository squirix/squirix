using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

/// <summary>Inclusive UUIDv7 millisecond fences for slots whose committed outcomes have been discarded.</summary>
[Mutable]
internal sealed class OperationFloors
{
    internal const long Maximum = 0xffffffffffff;
    private const int Width = sizeof(ushort) + sizeof(long);
    private readonly Lock _gate = new();
    private readonly SortedDictionary<int, long> _slots = [];

    internal static long Issued(string id) =>
        id.Length == 32 && id[12] == '7' && id[16] is '8' or '9' or 'a' or 'b' &&
        long.TryParse(id.AsSpan(0, 12), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var value)
            ? value
            : -1;

    internal static bool IsValid(ReadOnlySpan<byte> image)
    {
        if (image.IsEmpty || image.Length % Width != 0)
            return false;

        var previous = -1;
        while (!image.IsEmpty)
        {
            var slot = BinaryPrimitives.ReadUInt16LittleEndian(image);
            if (slot <= previous || slot >= RedisHashSlot.Count || BinaryPrimitives.ReadInt64LittleEndian(image[sizeof(ushort)..]) is < 0 or > Maximum)
                return false;

            previous = slot;
            image = image[Width..];
        }

        return true;
    }

    internal long Read(int slot)
    {
        lock (_gate)
            return _slots.GetValueOrDefault(slot, -1L);
    }

    internal void Observe(in GroupIdempotencyRecord record)
    {
        if (record.IsResolved && !record.RoutingKey.IsEmpty)
            Observe(record.OperationId, record.RoutingKey.Span);
    }

    internal void Observe(string id, ReadOnlySpan<byte> key)
    {
        var issued = Issued(id);
        if (issued >= 0)
            Advance(RedisHashSlot.GetSlot(key), issued);
    }

    internal void Advance(int slot, long issued)
    {
        if (slot is < 0 or >= RedisHashSlot.Count || issued is < 0 or > Maximum)
            throw new InvalidDataException("Invalid operation rejection floor.");

        lock (_gate)
        {
            if (issued > _slots.GetValueOrDefault(slot, -1L))
                _slots[slot] = issued;
        }
    }

    internal byte[] Capture()
    {
        lock (_gate)
        {
            var image = GC.AllocateUninitializedArray<byte>(_slots.Count * Width);
            var rest = image.AsSpan();
            foreach (var (slot, issued) in _slots)
            {
                BinaryPrimitives.WriteUInt16LittleEndian(rest, ushort.CreateChecked(slot));
                BinaryPrimitives.WriteInt64LittleEndian(rest[sizeof(ushort)..], issued);
                rest = rest[Width..];
            }

            return image;
        }
    }

    internal void Merge(ReadOnlySpan<byte> image)
    {
        if (image.IsEmpty)
            return;

        if (!IsValid(image))
            throw new InvalidDataException("Invalid snapshot operation floors.");

        while (!image.IsEmpty)
        {
            Advance(BinaryPrimitives.ReadUInt16LittleEndian(image), BinaryPrimitives.ReadInt64LittleEndian(image[sizeof(ushort)..]));
            image = image[Width..];
        }
    }
}
