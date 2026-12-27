using System;

namespace Squirix.Server;

/// <summary>A published half-open interval of the 64-bit keyspace.</summary>
public sealed class ClusterRange
{
    internal ClusterRange()
    {
    }

    /// <summary>Gets the range identity.</summary>
    public Guid RangeId { get; internal init; }

    /// <summary>Gets the first hash in the interval.</summary>
    public ulong StartInclusive { get; internal init; }

    /// <summary>Gets the exclusive upper bound, which may equal two to the power of 64.</summary>
    public UInt128 EndExclusive { get; internal init; }

    /// <summary>Gets the published owner group identifier.</summary>
    public Guid OwnerGroupId { get; internal init; }

    /// <summary>Gets the ownership epoch.</summary>
    public ulong OwnershipEpoch { get; internal init; }
}
