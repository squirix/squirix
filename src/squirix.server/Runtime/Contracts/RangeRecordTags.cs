using System.IO;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>Stable participant tags shared by the replica journal and the peer protocol.</summary>
internal static class RangeRecordTags
{
    internal static byte Encode(RangeTransferStep value) => value switch
    {
        RangeTransferStep.Freeze => 1,
        RangeTransferStep.Chunk => 2,
        RangeTransferStep.Seal => 3,
        RangeTransferStep.Activate => 4,
        RangeTransferStep.Publish => 5,
        RangeTransferStep.Retire => 6,
        RangeTransferStep.Abort => 7,
        RangeTransferStep.ReleaseFence => 8,
        _ => throw new InvalidDataException("Unknown range transfer tag."),
    };

    internal static byte Encode(RangeGeometryStep value) => value switch
    {
        RangeGeometryStep.Fence => 1,
        RangeGeometryStep.Apply => 2,
        RangeGeometryStep.Release => 3,
        RangeGeometryStep.Abort => 4,
        _ => throw new InvalidDataException("Unknown range geometry tag."),
    };

    internal static RangeGeometryStep ReadGeometry(byte tag) => tag switch
    {
        1 => RangeGeometryStep.Fence,
        2 => RangeGeometryStep.Apply,
        3 => RangeGeometryStep.Release,
        4 => RangeGeometryStep.Abort,
        _ => throw new InvalidDataException("Unknown range geometry tag."),
    };

    internal static RangeTransferStep ReadTransfer(byte tag) => tag switch
    {
        1 => RangeTransferStep.Freeze,
        2 => RangeTransferStep.Chunk,
        3 => RangeTransferStep.Seal,
        4 => RangeTransferStep.Activate,
        5 => RangeTransferStep.Publish,
        6 => RangeTransferStep.Retire,
        7 => RangeTransferStep.Abort,
        8 => RangeTransferStep.ReleaseFence,
        _ => throw new InvalidDataException("Unknown range transfer tag."),
    };
}
