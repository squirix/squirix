using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A half-open interval of the 64-bit keyspace. Only the topology map identifies published base ownership.</summary>
public sealed partial class KeyRange
{
    /// <summary>Gets the range identity.</summary>
    [JsonInclude]
    public Guid RangeId { get; internal init; }

    /// <summary>Gets the first hash in the interval.</summary>
    [JsonInclude]
    public ulong StartInclusive { get; internal init; }

    /// <summary>Gets the exclusive upper bound, which may equal two to the power of 64.</summary>
    [JsonInclude]
    public UInt128 EndExclusive { get; internal init; }

    /// <summary>Gets the owner group identifier for this version of the range.</summary>
    [JsonInclude]
    public Guid OwnerGroupId { get; internal init; }

    /// <summary>Gets the ownership epoch.</summary>
    [JsonInclude]
    public ulong OwnershipEpoch { get; internal init; }
}
