using System;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Runtime.Contracts;

internal sealed record RangeTransferIdentity(
    Guid Cluster,
    Guid Plan,
    Guid Attempt,
    RangeRoute Parent,
    ulong Start,
    UInt128 End,
    Guid Target,
    ulong SourceConfiguration,
    ulong TargetConfiguration,
    HandoffBoundary? After,
    HandoffBoundary? Through)
{
    internal bool IsValid()
    {
        var invalid = Cluster == Guid.Empty || Plan == Guid.Empty || Attempt == Guid.Empty || Parent.Id == Guid.Empty ||
            Parent.Owner == Guid.Empty || Target == Guid.Empty || Parent.Owner == Target || Parent.Epoch == 0 ||
            SourceConfiguration == 0 || TargetConfiguration == 0 || Start < Parent.Start || End > Parent.End ||
            End <= Start || Parent.End > RangeBoundaryCodec.EndOfSpace;
        return !invalid && TryHash(After, out var from) && TryHash(Through, out var to) &&
               (After == null || Through == null || from < to || (from == to && HandoffBoundary.Compare(After, Through) < 0));
    }

    internal bool Overlaps(RangeTransferIdentity other) =>
        Start < other.End && other.Start < End && !EndsBefore(this, other) && !EndsBefore(other, this);

    private static bool EndsBefore(RangeTransferIdentity first, RangeTransferIdentity second)
    {
        return first.Through != null && second.After != null &&
            first.TryHash(first.Through, out var end) && second.TryHash(second.After, out var start) &&
            (end < start || (end == start && HandoffBoundary.Compare(first.Through, second.After) <= 0));
    }

    private bool TryHash(HandoffBoundary? cursor, out ulong hash)
    {
        hash = 0;
        if (cursor == null)
            return true;
        if (!cursor.IsValid() || cursor.Namespace.Length is 0 or > 6144 || cursor.Key.Length is 0 or > 6144)
            return false;

        _ = WireReader.Utf8.GetCharCount(Convert.FromHexString(cursor.Namespace));
        hash = RangePartitioner.HashUtf8(Convert.FromHexString(cursor.Key));
        return hash >= Start && hash < End;
    }
}
