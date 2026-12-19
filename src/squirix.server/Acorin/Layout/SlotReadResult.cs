using System;
using System.Collections.Generic;

namespace Squirix.Server.Acorin.Layout;

/// <summary>Outcome of a slot lookup that returns a typed value.</summary>
/// <param name="Found">Indicates whether the key was present and not expired.</param>
/// <param name="Value">The retrieved value (may be <see langword="null" />).</param>
/// <typeparam name="T">The cache value type.</typeparam>
internal readonly record struct SlotReadResult<T>(bool Found, T? Value)
{
    /// <inheritdoc />
    public bool Equals(SlotReadResult<T> other) => Found == other.Found && EqualityComparer<T?>.Default.Equals(Value, other.Value);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(Found, Value);
}
