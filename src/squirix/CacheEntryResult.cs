using System;
using Squirix.Attributes;

namespace Squirix;

/// <summary>Outcome of a cache entry lookup.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
/// <param name="Found">Indicates whether the key was present and not expired.</param>
/// <param name="Entry">The cache entry when found.</param>
[Immutable]
public readonly record struct CacheEntryResult<T>(bool Found, CacheEntry<T>? Entry)
{
    /// <summary>Gets the opaque version of an entry in a dynamic cluster, when available.</summary>
    public string? VersionToken { get; init; }

    /// <summary>Gets the absolute expiration time when found.</summary>
    public DateTime? ExpiresUtc => Entry?.ExpiresUtc;

    /// <summary>Gets the entry value when found.</summary>
    public T? Value => Entry == null ? default : Entry.Value;
}
