using System;
using Squirix.Transport.Wire;

namespace Squirix.Server.Clustering;

/// <summary>A half-open interval of the 64-bit keyspace. Only the topology map identifies published base ownership.</summary>
public sealed class KeyRange
{
    internal KeyRange(in RangeRoute route)
    {
        RangeId = route.Id;
        StartInclusive = route.Start;
        EndExclusive = route.End;
        OwnerGroupId = route.Owner;
        OwnershipEpoch = route.Epoch;
    }

    /// <summary>Gets the range identity.</summary>
    public Guid RangeId { get; internal init; }

    /// <summary>Gets the first hash in the interval.</summary>
    public ulong StartInclusive { get; internal init; }

    /// <summary>Gets the exclusive upper bound, which may equal two to the power of 64.</summary>
    public UInt128 EndExclusive { get; internal init; }

    /// <summary>Gets the owner group identifier for this version of the range.</summary>
    public Guid OwnerGroupId { get; internal init; }

    /// <summary>Gets the ownership epoch.</summary>
    public ulong OwnershipEpoch { get; internal init; }
}
