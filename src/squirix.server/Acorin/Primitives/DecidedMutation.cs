namespace Squirix.Server.Acorin.Primitives;

/// <summary>A final after-image or a removal. The caller has already resolved all relative deadlines.</summary>
/// <typeparam name="T">The stored value type.</typeparam>
/// <param name="Key">Canonical storage key.</param>
/// <param name="Entry">The replacement or null for removal.</param>
/// <param name="EncodedLength">Known encoded entry length for memory accounting.</param>
/// <param name="Victim">The eviction decision carried by a capacity write.</param>
internal readonly record struct DecidedMutation<T>(SlotKey Key, EntryWrite<T>? Entry, int? EncodedLength = null, SlotKey? Victim = null);
