using System;
using System.Collections.Frozen;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>The fields of a pending write, carried without materializing a <see cref="SlotEntry{T}" />.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
/// <param name="Value">The value to store. May be <see langword="null" />.</param>
/// <param name="Version">The monotonic entry version.</param>
/// <param name="ExpiresUtc">The absolute UTC expiration time.</param>
/// <param name="Expiration">The relative expiration.</param>
/// <param name="Tags">Optional user-defined tags.</param>
/// <param name="ReplicaOrigin">The durable replica origin of the copy.</param>
/// <param name="InheritedVersion">The version inherited at handoff, when the copy moved groups.</param>
internal readonly record struct EntryWrite<T>(
    T? Value,
    long Version,
    DateTime? ExpiresUtc,
    TimeSpan? Expiration,
    FrozenDictionary<string, string>? Tags,
    EntryOrigin ReplicaOrigin = default,
    EntryInheritedVersion? InheritedVersion = null)
{
    /// <summary>Builds the entry object for paths that still take a <see cref="SlotEntry{T}" />.</summary>
    /// <returns>A new entry with these fields.</returns>
    internal SlotEntry<T> ToSlotEntry() => new(Value, Version, ExpiresUtc, Expiration, Tags) { ReplicaOrigin = ReplicaOrigin, InheritedVersion = InheritedVersion };
}
