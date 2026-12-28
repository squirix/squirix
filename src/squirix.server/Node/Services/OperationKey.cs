using System;
using System.Buffers.Binary;
using System.Buffers.Text;
using System.Runtime.InteropServices;

namespace Squirix.Server.Node.Services;

/// <summary>A portable locator, independently authorized on every read.</summary>
/// <param name="ClusterId">Persistent cluster identity.</param>
/// <param name="Kind">Domain of the retained record.</param>
/// <param name="Id">Domain identifier.</param>
/// <param name="Accepted">Index of the original decision.</param>
[StructLayout(LayoutKind.Auto)]
internal readonly record struct OperationKey(Guid ClusterId, ClusterOperationKind Kind, Guid Id, ulong Accepted)
{
    private const int Size = 41;

    internal static byte Code(ClusterOperationKind? kind) => kind switch
    {
        ClusterOperationKind.GroupDeclaration => 1,
        ClusterOperationKind.ReplicaMove => 2,
        ClusterOperationKind.MetadataReplacement => 3,
        ClusterOperationKind.Expansion => 4,
        ClusterOperationKind.NodeRemoval => 5,
        ClusterOperationKind.Placement => 6,
        ClusterOperationKind.RangeChange => 7,
        ClusterOperationKind.LeadershipTransfer => 8,
        ClusterOperationKind.PlacementEvaluation => 9,
        _ => 0,
    };

    internal static ClusterOperationKind? KindFromByte(byte code) => code switch
    {
        1 => ClusterOperationKind.GroupDeclaration,
        2 => ClusterOperationKind.ReplicaMove,
        3 => ClusterOperationKind.MetadataReplacement,
        4 => ClusterOperationKind.Expansion,
        5 => ClusterOperationKind.NodeRemoval,
        6 => ClusterOperationKind.Placement,
        7 => ClusterOperationKind.RangeChange,
        8 => ClusterOperationKind.LeadershipTransfer,
        9 => ClusterOperationKind.PlacementEvaluation,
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
