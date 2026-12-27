using System;
using System.Collections.Frozen;
using Squirix.Server.Acorin.Primitives;

namespace Squirix.Server.Acorin.Layout;

/// <summary>The fields stored or observed together for a cache entry.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
/// <param name="Value">The cached value.</param>
/// <param name="Version">The version.</param>
/// <param name="ExpiresUtc">The deadline, or <see langword="null" /> for none.</param>
/// <param name="Tags">The tags.</param>
internal readonly record struct CacheEntryRead<T>(T? Value, long Version, DateTime? ExpiresUtc, FrozenDictionary<string, string>? Tags)
{
    internal EntryInheritedVersion? InheritedVersion { get; init; }

    internal EntryOrigin ReplicaOrigin { get; init; }

    /// <summary>Builds the entry a read returns.</summary>
    /// <returns>A new entry with these fields.</returns>
    internal SlotEntry<T> ToSlotEntry() => new(Value, Version, ExpiresUtc, tags: Tags) { ReplicaOrigin = ReplicaOrigin, InheritedVersion = InheritedVersion };
}
