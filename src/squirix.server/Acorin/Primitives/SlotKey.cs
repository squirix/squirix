using System;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>Internal key representation stored with Acorin slot payloads.</summary>
/// <param name="Namespace">Cache namespace.</param>
/// <param name="Key">Key within the namespace.</param>
internal readonly record struct SlotKey(string Namespace, string Key)
{
    public override int GetHashCode() => Key == null ? NamespaceHash(Namespace) : LookupHash(Namespace, Key);

    public override string ToString() => string.IsNullOrEmpty(Namespace) ? Key : Compose(Namespace, Key);

    internal static SlotKey Default(string key) => new("default", key);

    internal static int LookupHash(string cacheName, ReadOnlySpan<char> key) => unchecked(NamespaceHash(cacheName) + string.GetHashCode(key, StringComparison.Ordinal));

    private static string Compose(string namespaceName, string key) => string.Create(
        namespaceName.Length + 1 + key.Length,
        (Namespace: namespaceName, Key: key),
        static (span, state) =>
        {
            state.Namespace.AsSpan().CopyTo(span);
            span[state.Namespace.Length] = ':';
            state.Key.AsSpan().CopyTo(span[(state.Namespace.Length + 1)..]);
        });

    private static int NamespaceHash(string? cacheName) => cacheName == null ? 0 : unchecked(StringComparer.Ordinal.GetHashCode(cacheName) * -1521134295);
}
