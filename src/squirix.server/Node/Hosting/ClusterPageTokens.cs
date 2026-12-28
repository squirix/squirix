using System;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Security.Cryptography;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Node.Hosting;

/// <summary>Authenticates fixed-size positions with an ephemeral key unique to the serving listener.</summary>
internal sealed class ClusterPageTokens
{
    private const int PayloadSize = 79;
    private const int TokenSize = PayloadSize + HMACSHA256.HashSizeInBytes;
    private readonly byte[] _key = RandomNumberGenerator.GetBytes(32);

    internal string Encode(ContinuationToken cursor)
    {
        Span<byte> bytes = stackalloc byte[TokenSize];
        _ = cursor.ClusterId.TryWriteBytes(bytes);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[16..], cursor.Revision);
        bytes[24] = cursor.Collection switch
        {
            ClusterCollection.Nodes => 1,
            ClusterCollection.Groups => 2,
            ClusterCollection.Ranges => 3,
            ClusterCollection.Operations => 4,
            _ => throw new ArgumentOutOfRangeException(nameof(cursor)),
        };
        bytes[25] = Convert.ToByte(cursor.Confirmed);
        _ = cursor.OwnerGroupId.GetValueOrDefault().TryWriteBytes(bytes[26..]);
        BinaryPrimitives.WriteInt32LittleEndian(bytes[42..], cursor.Position);
        bytes[46] = OperationKey.Code(cursor.OperationKind);
        _ = cursor.OperationId.GetValueOrDefault().TryWriteBytes(bytes[47..]);
        _ = cursor.TargetGroupId.GetValueOrDefault().TryWriteBytes(bytes[63..]);
        _ = HMACSHA256.HashData(_key, bytes[..PayloadSize], bytes[PayloadSize..]);
        return Base64Url.EncodeToString(bytes);
    }

    internal ContinuationToken? Decode(string token)
    {
        Span<byte> bytes = stackalloc byte[TokenSize];
        if (token.Length != Base64Url.GetEncodedLength(TokenSize) || !Base64Url.TryDecodeFromChars(token, bytes, out var length) || length != TokenSize)
            return null;

        Span<byte> tag = stackalloc byte[HMACSHA256.HashSizeInBytes];
        _ = HMACSHA256.HashData(_key, bytes[..PayloadSize], tag);
        if (!CryptographicOperations.FixedTimeEquals(tag, bytes[PayloadSize..]))
            return null;

        var owner = new Guid(bytes.Slice(26, 16));
        var operation = new Guid(bytes.Slice(47, 16));
        var target = new Guid(bytes.Slice(63, 16));
        var query = new PageQuery
        {
            RequireCatalogQuorum = bytes[25] != 0,
            OwnerGroupId = owner == Guid.Empty ? null : owner,
            OperationKind = OperationKey.KindFromByte(bytes[46]),
            OperationId = operation == Guid.Empty ? null : operation,
            TargetGroupId = target == Guid.Empty ? null : target,
        };
        return new ContinuationToken(
            new Guid(bytes[..16]),
            BinaryPrimitives.ReadUInt64LittleEndian(bytes[16..]),
            bytes[24] switch
            {
                1 => ClusterCollection.Nodes,
                2 => ClusterCollection.Groups,
                3 => ClusterCollection.Ranges,
                _ => ClusterCollection.Operations,
            },
            query,
            BinaryPrimitives.ReadInt32LittleEndian(bytes[42..]));
    }
}
