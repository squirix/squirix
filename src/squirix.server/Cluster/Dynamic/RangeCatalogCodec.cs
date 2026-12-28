using System;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

internal static class RangeCatalogCodec
{
    internal const ushort Version = 4;
    internal const int Width = 16 + 16 + sizeof(ulong) + (2 * RangeBoundaryCodec.FiniteSize);
    private const int Header = 4 + 1 + 1 + sizeof(int);

    internal static byte[] Pack(RangeCatalogState state, ReadOnlySpan<byte> membership, int maximum)
    {
        var metadata = JsonSerializer.SerializeToUtf8Bytes(state.Metadata, RangeCatalogJsonContext.Default.Metadata);
        var length = Header + (long.CreateChecked(state.Routes.Length) * Width) + metadata.Length + membership.Length;
        if (!state.Routes.IsEmpty)
            length -= sizeof(ulong);

        if (length > maximum)
            throw new InvalidDataException("Range checkpoint exceeds the closed message limit.");

        var bytes = GC.AllocateArray<byte>(int.CreateChecked(length));
        "SQR3"u8.CopyTo(bytes);
        bytes[4] = 1;
        bytes[5] = byte.CreateChecked(state.Metadata.Transfers.IsDefault ? 1 : 2);
        BinaryPrimitives.WriteInt32BigEndian(bytes.AsSpan(6), metadata.Length);
        var rest = bytes.AsSpan(Header);
        foreach (var route in state.Routes)
        {
            _ = route.Id.TryWriteBytes(rest, true, out _);
            _ = route.Owner.TryWriteBytes(rest[16..], true, out _);
            BinaryPrimitives.WriteUInt64BigEndian(rest[32..], route.Epoch);
            if (!RangeBoundaryCodec.TryWrite(rest[40..], route.Start, false, out var first) || !RangeBoundaryCodec.TryWrite(
                    rest[(40 + first)..],
                    route.End,
                    route.End == RangeBoundaryCodec.EndOfSpace,
                    out var last))
                throw new InvalidDataException("Invalid range boundary.");

            rest = rest[(40 + first + last)..];
        }

        metadata.CopyTo(rest);
        membership.CopyTo(rest[metadata.Length..]);
        return bytes;
    }

    internal static RangeCatalogState Read(ReadOnlySpan<byte> bytes, int count, ulong revision, out int consumed)
    {
        if (bytes.Length < Header || !bytes.StartsWith("SQR3"u8) || bytes[4] != 1 || bytes[5] is not (1 or 2) || count < 0 || count > (bytes.Length - Header + sizeof(ulong)) / Width)
            throw new InvalidDataException("Invalid range checkpoint header.");

        var length = BinaryPrimitives.ReadInt32BigEndian(bytes[6..]);
        var rest = bytes[Header..];
        var routes = ImmutableArray.CreateBuilder<RangeRoute>(count);
        for (var i = 0; i < count; i++)
        {
            var final = i == count - 1;
            var size = final ? Width - sizeof(ulong) : Width;
            if (!RangeBoundaryCodec.TryRead(rest.Slice(40, 9), false, out var start) || !RangeBoundaryCodec.TryRead(rest[49..size], final, out var end))
                throw new InvalidDataException("Malformed range checkpoint boundary.");

            routes.Add(new RangeRoute(new Guid(rest[..16], true), (ulong)start, end, new Guid(rest.Slice(16, 16), true), BinaryPrimitives.ReadUInt64BigEndian(rest[32..])));
            rest = rest[size..];
        }

        if (length <= 0 || length > rest.Length)
            throw new InvalidDataException("Missing range metadata or membership.");

        consumed = bytes.Length - rest.Length + length;
        try
        {
            var metadata = JsonSerializer.Deserialize(rest[..length], RangeCatalogJsonContext.Default.Metadata) ?? ThrowMissingMetadata();
            return metadata.Transfers.IsDefault != (bytes[5] == 1)
                ? throw new InvalidDataException("Incompatible leadership transfer history.")
                : new RangeCatalogState(revision, routes.MoveToImmutable(), metadata);
        }
        catch (JsonException error)
        {
            throw new InvalidDataException("Malformed range catalog metadata.", error);
        }
    }

    private static RangeCatalogMetadata ThrowMissingMetadata() => throw new InvalidDataException("Range metadata is null.");
}
