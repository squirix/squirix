using System;
using System.Buffers;
using System.Text;
using Squirix.Server.Attributes;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>An exclusive bound in unsigned byte order over namespace bytes and full key bytes.</summary>
/// <param name="Namespace">The lowercase hex bytes of the namespace.</param>
/// <param name="Key">The lowercase hex bytes of the full key within the namespace.</param>
[Immutable]
internal sealed record HandoffBoundary(string Namespace, string Key)
{
    private static readonly SearchValues<char> Hex = SearchValues.Create("0123456789abcdef");

    internal static int Compare(HandoffBoundary left, HandoffBoundary right)
    {
        var order = string.CompareOrdinal(left.Namespace, right.Namespace);
        return order == 0 ? string.CompareOrdinal(left.Key, right.Key) : order;
    }

    internal static HandoffBoundary FromKey(string cache, ReadOnlySpan<byte> key) =>
        new(Convert.ToHexStringLower(Encoding.UTF8.GetBytes(cache)), Convert.ToHexStringLower(key));

    internal static bool IsHex(string? value) =>
        value?.Length % 2 == 0 && !value.AsSpan().ContainsAnyExcept(Hex);

    internal bool IsValid() => IsHex(Namespace) && IsHex(Key);

    internal bool IsAfter(HandoffBoundary? previous) => previous == null || Compare(this, previous) > 0;
}
