using System;
using System.Buffers.Binary;
using System.Text;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.UnitTests.Persistence.Replication;

internal static class EarlierGroupMemberState
{
    internal const string GroupId = "member-state";

    /// <summary>Builds a metadata file image whose first slot holds a record of the earlier version.</summary>
    /// <returns>The image of the whole file.</returns>
    internal static byte[] EarlierImage()
    {
        var payload = EncodeEarlier(GroupId, 4UL);
        var image = new byte[GroupMetadataSlots.FileSize];
        BinaryPrimitives.WriteUInt32LittleEndian(image, 0x534D5153u);
        image[4] = 1;
        BinaryPrimitives.WriteUInt64LittleEndian(image.AsSpan(5), 1UL);
        BinaryPrimitives.WriteInt32LittleEndian(image.AsSpan(13), payload.Length);
        payload.CopyTo(image, 17);
        var crcOffset = 17 + payload.Length;
        BinaryPrimitives.WriteUInt32LittleEndian(image.AsSpan(crcOffset), Crc32C.Compute(image.AsSpan(0, crcOffset)));
        return image;
    }

    /// <summary>Encodes a record in the layout of version one: the four ulongs, then the three length-prefixed fields.</summary>
    /// <param name="groupId">The replica group identifier.</param>
    /// <param name="term">The current term.</param>
    /// <returns>The sealed record.</returns>
    internal static byte[] EncodeEarlier(string groupId, ulong term)
    {
        var id = Encoding.UTF8.GetBytes(groupId);
        var bytes = new byte[5 + 32 + 4 + id.Length + 4 + 4 + 4];
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, 0x4D525153u);
        bytes[4] = 1;
        BinaryPrimitives.WriteUInt64LittleEndian(bytes.AsSpan(13), term);
        BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(37), id.Length);
        id.CopyTo(bytes, 41);
        Reseal(bytes);
        return bytes;
    }

    internal static void Reseal(byte[] bytes) =>
        BinaryPrimitives.WriteUInt32LittleEndian(bytes.AsSpan(bytes.Length - 4), Crc32C.Compute(bytes.AsSpan(4, bytes.Length - 8)));
}
