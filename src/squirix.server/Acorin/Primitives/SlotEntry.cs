using System;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>The entry stored under a slot key: value, version, deadlines, and tags.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
internal sealed class SlotEntry<T>
{
    /// <summary>Initializes a new instance of the <see cref="SlotEntry{T}" /> class.</summary>
    [SetsRequiredMembers]
    internal SlotEntry()
    {
        Version = 1;
    }

    /// <summary>Initializes a new instance of the <see cref="SlotEntry{T}" /> class.</summary>
    /// <param name="value">The value to store.</param>
    /// <param name="version">The monotonic entry version.</param>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <param name="tags">Optional user-defined tags.</param>
    [SetsRequiredMembers]
    internal SlotEntry(T? value, long version = 1, DateTime? expiresUtc = null, TimeSpan? expiration = null, FrozenDictionary<string, string>? tags = null)
    {
        Value = value;
        Version = version;
        ExpiresUtc = expiresUtc;
        Expiration = expiration;
        Tags = tags;
    }

    /// <summary>Gets the relative expiration, measured from the entry write time.</summary>
    internal TimeSpan? Expiration { get; init; }

    /// <summary>Gets the absolute UTC expiration time.</summary>
    internal DateTime? ExpiresUtc { get; init; }

    /// <summary>Gets the origin inherited at handoff, when the copy moved groups.</summary>
    internal EntryInheritedVersion? InheritedVersion { get; init; }

    /// <summary>Gets the replica origin of the stored copy.</summary>
    internal EntryOrigin ReplicaOrigin { get; init; }

    /// <summary>Gets the optional user-defined tags.</summary>
    internal FrozenDictionary<string, string>? Tags { get; init; }

    /// <summary>Gets the value to store. May be <see langword="null" />.</summary>
    internal required T? Value { get; init; }

    /// <summary>Gets the monotonic entry version.</summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the value is less than 1.</exception>
    internal long Version
    {
        get;
        init
        {
            if (value < 1)
                throw new ArgumentOutOfRangeException(nameof(value), "Version must be >= 1.");

            field = value;
        }
    }

    /// <summary>Copies the stored fields into a pending-write value.</summary>
    /// <returns>The write fields of this entry.</returns>
    internal EntryWrite<T> ToEntryWrite() => new(Value, Version, ExpiresUtc, Expiration, Tags, ReplicaOrigin, InheritedVersion);
}
