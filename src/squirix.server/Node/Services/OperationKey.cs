using System;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Runtime.InteropServices;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

/// <summary>A portable locator, independently authorized on every read.</summary>
/// <param name="ClusterId">Persistent cluster identity.</param>
/// <param name="Kind">Domain of the retained record.</param>
/// <param name="Id">Domain identifier.</param>
/// <param name="Accepted">Index of the original decision.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct OperationKey(Guid ClusterId, OperationKind Kind, Guid Id, ulong Accepted)
{
    private const int Size = 41;

    internal static byte Code(OperationKind? kind) => kind switch
    {
        OperationKind.GroupDeclaration => 1,
        OperationKind.ReplicaMove => 2,
        OperationKind.MetadataReplacement => 3,
        OperationKind.Expansion => 4,
        OperationKind.NodeRemoval => 5,
        OperationKind.Placement => 6,
        OperationKind.RangeChange => 7,
        OperationKind.LeadershipTransfer => 8,
        OperationKind.PlacementEvaluation => 9,
        _ => 0,
    };

    internal static OperationKind? KindFromByte(byte code) => code switch
    {
        1 => OperationKind.GroupDeclaration,
        2 => OperationKind.ReplicaMove,
        3 => OperationKind.MetadataReplacement,
        4 => OperationKind.Expansion,
        5 => OperationKind.NodeRemoval,
        6 => OperationKind.Placement,
        7 => OperationKind.RangeChange,
        8 => OperationKind.LeadershipTransfer,
        9 => OperationKind.PlacementEvaluation,
        _ => null,
    };

    internal static OperationKey? Decode(string? reference)
    {
        Span<byte> bytes = stackalloc byte[Size];
        if (reference == null || reference.Length != Base64Url.GetEncodedLength(Size) ||
            !Base64Url.TryDecodeFromChars(reference, bytes, out var length) || length != Size || KindFromByte(bytes[16]) is not { } kind)
            return null;

        var key = new OperationKey(new Guid(bytes[..16]), kind, new Guid(bytes.Slice(17, 16)), BinaryPrimitives.ReadUInt64LittleEndian(bytes[33..]));
        return key.ClusterId != Guid.Empty && key.Id != Guid.Empty && key.Accepted != 0 && string.Equals(reference, key.Encode(), StringComparison.Ordinal)
            ? key
            : null;
    }

    internal string Encode()
    {
        Span<byte> bytes = stackalloc byte[Size];
        _ = ClusterId.TryWriteBytes(bytes);
        bytes[16] = Code(Kind);
        _ = Id.TryWriteBytes(bytes[17..]);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[33..], Accepted);
        return Base64Url.EncodeToString(bytes);
    }
}
