using System;
using System.Buffers.Binary;
using Squirix.Server.Core;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Serialization.Wire;

/// <summary>Maps committed versions to and from their binary wire representation.</summary>
internal static class ServerCacheVersion
{
    internal static ReadOnlyMemory<byte>? Encode(in ReplicaEntryOrigin origin)
    {
        if (!origin.IsKnown)
            return null;

        var bytes = GC.AllocateUninitializedArray<byte>(EntryVersionWire.Size);
        bytes[0] = EntryVersionWire.Version;
        _ = origin.Group.TryWriteBytes(bytes.AsSpan(1, 16));
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(17), origin.Index);
        return bytes;
    }

    internal static ReplicaEntryVersion? Decode(ReadOnlySpan<byte> version) =>
        EntryVersionWire.HasShape(version)
            ? new ReplicaEntryVersion(new ReplicaEntryOrigin(new Guid(version.Slice(1, 16)), BinaryPrimitives.ReadUInt64LittleEndian(version[17..])))
            : null;
}
