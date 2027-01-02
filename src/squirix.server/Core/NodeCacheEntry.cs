using System;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using Squirix.Server.Attributes;

namespace Squirix.Server.Core;

/// <summary>
/// Represents a cache item in the server runtime. Contains the typed value, expiration metadata,
/// and optional extension-facing entry metadata (tags and monotonic version).
/// </summary>
/// <typeparam name="T">The value type stored in the entry. Can be a primitive or a POCO serialized by the configured serializer.</typeparam>
[Immutable]
public sealed class NodeCacheEntry<T>
{
    private readonly long _expires = EntryDeadline.None;

    /// <summary>Plain entries have no metadata. A replica without tags or conditional versions needs only its origin.</summary>
    private readonly EntryMetadata? _metadata;

    /// <summary>Initializes a new instance of the <see cref="NodeCacheEntry{T}" /> class.</summary>
    public NodeCacheEntry()
    {
        Version = 1;
    }

    /// <summary>Initializes a new instance of the <see cref="NodeCacheEntry{T}" /> class.</summary>
    /// <param name="value">The value to store.</param>
    /// <param name="version">The monotonic entry version.</param>
    /// <param name="expiresUtc">The absolute UTC expiration time.</param>
    /// <param name="expiration">The relative expiration.</param>
    /// <param name="tags">Optional user-defined tags.</param>
    [SetsRequiredMembers]
    public NodeCacheEntry(T? value, long version = 1, DateTime? expiresUtc = null, TimeSpan? expiration = null, FrozenDictionary<string, string>? tags = null)
    {
        Value = value;
        Version = version;
        ExpiresUtc = expiresUtc;
        Expiration = expiration;
        if (tags != null)
            _metadata = new EntryDetails { Tags = tags };
    }

    [SetsRequiredMembers]
    internal NodeCacheEntry(T? value, DistributedCacheWrite write)
        : this(value, expiresUtc: write.DeadlineForSizing)
    {
        _metadata = new EntryDetails { PendingWrite = write };
    }

    [SetsRequiredMembers]
    private NodeCacheEntry(NodeCacheEntry<T> entry, long decision, long observed)
        : this(entry.Value, entry.Version, entry.ExpiresUtc, entry.Expiration)
    {
        _metadata = entry.Details is { } details
            ? details with { DecisionTicks = decision, ObservedTicks = observed }
            : new EntryDetails { Origin = entry.ReplicaOrigin, DecisionTicks = decision, ObservedTicks = observed };
    }

    /// <summary>
    /// Gets the relative expiration, measured from the entry write time. The entry expires at the earliest of this
    /// deadline and <see cref="ExpiresUtc" />, so the two combine instead of overriding each other.
    /// </summary>
    public TimeSpan? Expiration { get; init; }

    /// <summary>
    /// Gets the absolute UTC expiration time. The entry expires at the earliest of this time and the
    /// <see cref="Expiration" /> deadline.
    /// </summary>
    public DateTime? ExpiresUtc
    {
        get => EntryDeadline.Decode(_expires);
        init => _expires = EntryDeadline.Encode(value);
    }

    /// <summary>
    /// Gets optional user-defined tags for extension packages (for example tag invalidation).
    /// Not part of the v0.1 basic <c language="csharp">Squirix</c> client contract.
    /// </summary>
    public FrozenDictionary<string, string>? Tags => Details?.Tags;

    /// <summary>Gets the value to store. May be <see langword="null" />.</summary>
    public required T? Value { get; init; }

    /// <summary>
    /// Gets the monotonic entry version used by extension packages for optimistic concurrency.
    /// Not part of the v0.1 basic <c language="csharp">Squirix</c> client contract.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the value is less than 1.</exception>
    public long Version
    {
        get;
        init
        {
            if (value < 1)
                throw new ArgumentOutOfRangeException(nameof(value), "Version must be >= 1.");

            field = value;
        }
    }

    internal ReplicaEntryOrigin CurrentVersion => InheritedVersion?.Origin ?? ReplicaOrigin;

    internal ReplicaEntryVersion? ExpectedVersion
    {
        get => Details?.Expected;
        init => _metadata = value == null ? _metadata : WithExpected(value);
    }

    internal bool HasOptionalMetadata => _metadata != null || _expires != EntryDeadline.None || Expiration != null;

    internal ReplicaEntryVersion? InheritedVersion
    {
        get => Details?.Inherited;
        init => _metadata = value == null ? _metadata : WithInherited(value);
    }

    internal DistributedCacheWrite? PendingWrite => Details?.PendingWrite;

    internal ReplicaEntryOrigin ReplicaOrigin
    {
        get => _metadata?.Origin ?? default;
        init => _metadata = WithOrigin(in value);
    }

    internal bool HasObservation => Details?.ObservedTicks > 0;

    internal long DecisionTicks => Details?.DecisionTicks ?? 0;

    private EntryDetails? Details => _metadata as EntryDetails;

    /// <summary>Normalizes a value to a form the durable codecs store directly.</summary>
    /// <param name="value">The value to normalize.</param>
    /// <returns>The value itself when it is a primitive or already a JSON value, a primitive for a scalar JSON element, otherwise its JSON bytes.</returns>
    internal static object? NormalizeValue(T? value)
    {
        return value switch
        {
            null or bool or string or byte[] or sbyte or byte or short or ushort or int or uint or long or float or double or decimal => value,
            _ => NormalizeStructured(value),
        };
    }

    internal NodeCacheEntry<T> MoveToReplica(in ReplicaEntryOrigin origin) =>
        new(Value, Version, ExpiresUtc, Expiration, Tags) { ReplicaOrigin = origin, InheritedVersion = InheritedVersion ?? new ReplicaEntryVersion(ReplicaOrigin) };

    internal object? Normalize() => NormalizeValue(Value);

    internal TimeSpan RemainingAt(DateTime now)
    {
        var observed = Details?.ObservedTicks is > 0 and var ticks ? ticks : Math.Max(now.Ticks, DecisionTicks);
        return TimeSpan.FromTicks(Math.Max(0, ExpiresUtc.GetValueOrDefault().Ticks - observed));
    }

    /// <summary>Bounds reported TTL without changing the deadline used for expiry, replay or replication.</summary>
    /// <param name="decision">The committed write time of this version.</param>
    /// <returns>A read projection with the original absolute deadline.</returns>
    internal NodeCacheEntry<T> WithDecisionTime(DateTime decision) => new(this, decision.Ticks, 0);

    internal NodeCacheEntry<T> WithObservation(DateTime observed) => new(this, DecisionTicks, observed.Ticks);

    internal NodeCacheEntry<T> WithReplicaOrigin(in ReplicaEntryOrigin origin) => new(Value, Version, ExpiresUtc, Expiration, Tags) { ReplicaOrigin = origin };

    private static object? NormalizeElement(JsonElement element) => element.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.String => element.GetString(),
        _ => JsonUtf8Value.FromElement(element),
    };

    /// <summary>Normalizes a non-primitive cache value.</summary>
    /// <param name="value">The value.</param>
    /// <returns>The value in a form the durable codecs can write.</returns>
    /// <remarks>
    /// An object is serialized through <see cref="object" /> so STJ resolves the runtime type, not the declared entry type <typeparamref name="T" />;
    /// otherwise base/interface-declared entries lose derived properties before persistence.
    /// </remarks>
    private static object? NormalizeStructured(T value) => value switch
    {
        JsonUtf8Value or StoredValue => value,
        JsonElement element => NormalizeElement(element),
        DistributedCacheWrite write => write.Envelope.Bytes,
        _ => ServerJsonSerializer.SerializeToJsonValue<object?>(value),
    };

    private EntryDetails WithExpected(ReplicaEntryVersion expected) =>
        Details is { } details ? details with { Expected = expected } : new EntryDetails { Origin = ReplicaOrigin, Expected = expected };

    private EntryDetails WithInherited(ReplicaEntryVersion inherited) =>
        Details is { } details ? details with { Inherited = inherited } : new EntryDetails { Origin = ReplicaOrigin, Inherited = inherited };

    private EntryMetadata? WithOrigin(in ReplicaEntryOrigin origin) => _metadata switch
    {
        null when origin == default => null,
        null => new EntryMetadata { Origin = origin },
        _ => _metadata with { Origin = origin },
    };

    [Immutable]
    private sealed record EntryDetails : EntryMetadata
    {
        internal long DecisionTicks { get; init; }

        internal long ObservedTicks { get; init; }

        internal ReplicaEntryVersion? Expected { get; init; }

        internal ReplicaEntryVersion? Inherited { get; init; }

        internal DistributedCacheWrite? PendingWrite { get; init; }

        internal FrozenDictionary<string, string>? Tags { get; init; }
    }

    [Immutable]
    private record EntryMetadata
    {
        internal ReplicaEntryOrigin Origin { get; init; }
    }
}
