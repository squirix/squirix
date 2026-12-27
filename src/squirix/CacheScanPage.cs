using System.Collections.Immutable;
using Squirix.Attributes;

namespace Squirix;

/// <summary>A page of cache keys and a continuation for the same committed routing revision.</summary>
/// <param name="Keys">Keys observed in this page.</param>
/// <param name="NextCursor">The opaque continuation, or <see langword="null" /> at the end of the scan.</param>
[Immutable]
public readonly record struct CacheScanPage(ImmutableArray<string> Keys, string? NextCursor);
