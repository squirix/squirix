using System;
using Squirix.Attributes;

namespace Squirix;

/// <summary>Reports the observed result of clearing one data group in a dynamic cluster.</summary>
/// <param name="GroupId">The serving group identifier from the committed routing revision.</param>
/// <param name="RemovedCount">The number of removals acknowledged by this group.</param>
/// <param name="Error">The failure that stopped the group, or <see langword="null" /> on completion.</param>
[Immutable]
public readonly record struct CacheClearGroupResult(string GroupId, long RemovedCount, Exception? Error)
{
    /// <summary>Gets a value indicating whether the group completed its enumeration and removals.</summary>
    public bool Succeeded => Error == null;
}
