using System;
using System.Collections.Generic;

namespace Squirix.Server.Acorin.Layout;

/// <summary>A value read that also carries the deadline of the stored entry.</summary>
/// <typeparam name="T">The cache value type.</typeparam>
internal readonly record struct SlotRead<T>
{
    private const long MissState = 0;
    private const long NoDeadlineState = 1;
    private const long DeadlineStateOffset = 2;

    private readonly long _state;

    /// <summary>Initializes a new instance of the <see cref="SlotRead{T}" /> struct.</summary>
    /// <param name="found">Whether the key was present.</param>
    /// <param name="value">The stored value (may be <see langword="null" />); ignored for a miss.</param>
    /// <param name="expiresUtc">The absolute UTC deadline of the stored entry, or <see langword="null" /> for none; ignored for a miss.</param>
    internal SlotRead(bool found, T? value, DateTime? expiresUtc)
    {
        if (!found)
            return;

        Value = value;
        _state = expiresUtc is { } deadline ? deadline.Ticks + DeadlineStateOffset : NoDeadlineState;
    }

    /// <summary>Gets a value indicating whether the key was present.</summary>
    internal bool Found => _state != MissState;

    /// <summary>Gets the stored value (may be <see langword="null" />); the default for a miss.</summary>
    internal T? Value { get; }

    /// <summary>Gets the absolute UTC deadline of the stored entry, or <see langword="null" /> for none or for a miss.</summary>
    internal DateTime? ExpiresUtc => _state >= DeadlineStateOffset ? new DateTime(_state - DeadlineStateOffset, DateTimeKind.Utc) : null;

    /// <inheritdoc />
    public bool Equals(SlotRead<T> other) => _state == other._state && EqualityComparer<T?>.Default.Equals(Value, other.Value);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(_state, Value);
}
