using System;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Attributes;

namespace Squirix.Server.Collections;

/// <summary>Stores one item inline or borrows an array. The default value is empty.</summary>
/// <typeparam name="T">Element type.</typeparam>
[Immutable]
internal readonly struct OneOrMany<T>
{
    [AllowNull]
    private readonly T _item;

    /// <summary>Null denotes no elements. The shared empty array marks an inline element, including null or default(T).</summary>
    private readonly T[]? _items;

    internal OneOrMany(T item)
    {
        _item = item;
        _items = [];
    }

    /// <summary>Initializes a new instance of the <see cref="OneOrMany{T}"/> struct without copying the array.</summary>
    /// <param name="items">Elements in iteration order.</param>
    internal OneOrMany(T[] items)
    {
        ArgumentNullException.ThrowIfNull(items);
        _item = default;
        _items = items.Length == 0 ? null : items;
    }

    internal int Count => _items == null ? 0 : Math.Max(1, _items.Length);

    internal T this[int index]
    {
        get
        {
            ArgumentOutOfRangeException.ThrowIfNegative(index);
            ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(index, Count);
            return _items is { Length: > 0 } ? _items[index] : _item;
        }
    }

    /// <summary>Enumerates without converting the sequence or the enumerator to an interface.</summary>
    /// <returns>A value-type cursor.</returns>
    public Enumerator GetEnumerator() => new(this);

    internal struct Enumerator
    {
        private readonly OneOrMany<T> _source;
        private int _index;

        internal Enumerator(OneOrMany<T> source)
        {
            _source = source;
            _index = -1;
        }

        /// <summary>Gets the current element.</summary>
        public readonly T Current => _source[_index];

        /// <summary>Advances to the next element.</summary>
        /// <returns>Whether the cursor reached an element.</returns>
        public bool MoveNext() => ++_index < _source.Count;
    }
}
