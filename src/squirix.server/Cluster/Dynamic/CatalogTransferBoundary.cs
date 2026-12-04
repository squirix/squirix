using System;
using System.Buffers;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>An exclusive bound in unsigned byte order over namespace bytes and full key bytes.</summary>
/// <param name="Namespace">The lowercase hex bytes of the namespace.</param>
/// <param name="Key">The lowercase hex bytes of the full key within the namespace.</param>
[Immutable]
internal sealed record CatalogTransferBoundary(string Namespace, string Key)
{
    private static readonly SearchValues<char> Hex = SearchValues.Create("0123456789abcdef");

    internal static bool IsHex(string? value) =>
        value?.Length % 2 == 0 && !value.AsSpan().ContainsAnyExcept(Hex);

    internal bool IsValid() => IsHex(Namespace) && IsHex(Key);

    internal bool IsAfter(CatalogTransferBoundary? previous)
    {
        if (previous == null)
            return true;

        var order = string.CompareOrdinal(Namespace, previous.Namespace);
        return order > 0 || (order == 0 && string.CompareOrdinal(Key, previous.Key) > 0);
    }
}
